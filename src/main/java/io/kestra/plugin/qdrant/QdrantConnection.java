package io.kestra.plugin.qdrant;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.ForwardingClientCallListener;
import io.grpc.HttpConnectProxiedSocketAddress;
import io.grpc.LoadBalancerProvider;
import io.grpc.LoadBalancerRegistry;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.models.tasks.common.FetchOutput;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;
import io.qdrant.client.ConditionFactory;
import io.qdrant.client.PointIdFactory;
import io.qdrant.client.QdrantClient;
import io.qdrant.client.QdrantGrpcClient;
import io.qdrant.client.ValueFactory;
import io.qdrant.client.grpc.Common;
import io.qdrant.client.grpc.JsonWithInt;
import io.qdrant.client.grpc.Points;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class QdrantConnection extends Task implements QdrantConnectionInterface {

    @Schema(
        title = "The host of the Qdrant instance",
        description = "The hostname or IP address of the Qdrant gRPC endpoint."
    )
    @NotNull
    @PluginProperty(group = "connection")
    protected Property<String> host;

    @Schema(
        title = "The port of the Qdrant instance",
        description = "The gRPC port of the Qdrant instance (default 6334)."
    )
    @Builder.Default
    @PluginProperty(group = "connection")
    protected Property<Integer> port = Property.ofValue(6334);

    @Schema(
        title = "API key",
        description = "The API key for authentication with Qdrant."
    )
    @PluginProperty(group = "connection", secret = true)
    @ToString.Exclude
    protected Property<String> apiKey;

    @Schema(
        title = "Enable TLS",
        description = "Whether to use TLS/SSL for secure gRPC connection."
    )
    @Builder.Default
    @PluginProperty(group = "connection")
    protected Property<Boolean> tlsEnabled = Property.ofValue(false);

    @Schema(
        title = "Proxy configuration",
        description = """
            HTTP proxy used to reach Qdrant, for example when the workers can only get out through a proxy. \
            The gRPC traffic is tunnelled with HTTP `CONNECT`, with Basic authentication when `username` and `password` are set. \
            The proxy is used when `address` is set, and then `type: HTTP` and `port` are required \
            (`type` defaults to `DIRECT`, which means no proxy). `SOCKS` proxies and non-Basic proxy authentication (NTLM, Kerberos) are not supported. \
            Use `secret()` for the credentials."""
    )
    @PluginProperty(group = "connection")
    @ToString.Exclude
    protected ProxyConfiguration proxy;

    public QdrantClient buildClient(RunContext runContext) throws IllegalVariableEvaluationException {
        ensurePickFirstRegistered();

        var rHost = runContext.render(this.host).as(String.class).orElseThrow(() -> new IllegalArgumentException("'host' is required"));
        rHost = rHost.replaceFirst("^https?://", "");
        var rPort = runContext.render(this.port).as(Integer.class).orElse(6334);
        validateRange("port", rPort, 1, 65535);
        var rApiKey = runContext.render(this.apiKey).as(String.class).orElse(null);
        var rTlsEnabled = runContext.render(this.tlsEnabled).as(Boolean.class).orElse(false);

        var rProxyAddress = this.proxy == null
            ? null
            : runContext.render(this.proxy.getAddress()).as(String.class).filter(a -> !a.isBlank()).orElse(null);

        var builder = rProxyAddress == null
            ? QdrantGrpcClient.newBuilder(rHost, rPort, rTlsEnabled)
            : QdrantGrpcClient.newBuilder(buildProxiedChannel(runContext, rHost, rPort, rTlsEnabled, rProxyAddress), true);
        if (rApiKey != null && !rApiKey.isBlank()) {
            builder.withApiKey(rApiKey);
        }

        return new QdrantClient(builder.build());
    }

    private ManagedChannel buildProxiedChannel(
        RunContext runContext, String rHost, int rPort, boolean rTls, String rProxyAddress
    ) throws IllegalVariableEvaluationException {
        var rType = runContext.render(this.proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        if (rType == Proxy.Type.SOCKS) {
            throw new IllegalArgumentException("Qdrant proxy type SOCKS is not supported, use HTTP");
        }
        if (rType != Proxy.Type.HTTP) {
            throw new IllegalArgumentException("'proxy.type' must be HTTP when 'proxy.address' is set");
        }
        var rProxyPort = runContext.render(this.proxy.getPort()).as(Integer.class)
            .orElseThrow(() -> new IllegalArgumentException("'proxy.port' is required when 'proxy.address' is set"));
        validateRange("proxy.port", rProxyPort, 1, 65535);
        var rUsername = runContext.render(this.proxy.getUsername()).as(String.class).filter(u -> !u.isEmpty()).orElse(null);
        var rPassword = runContext.render(this.proxy.getPassword()).as(String.class).filter(p -> !p.isEmpty()).orElse(null);

        var channelBuilder = ManagedChannelBuilder.forAddress(rHost, rPort);
        if (rTls) {
            channelBuilder.useTransportSecurity();
        } else {
            channelBuilder.usePlaintext();
        }
        // Same string as QdrantGrpcClient.Builder; the version is read from the jar manifest and may be absent
        var sdkVersion = QdrantGrpcClient.class.getPackage().getImplementationVersion();
        channelBuilder.userAgent("java-client/" + (sdkVersion == null ? "unknown" : sdkVersion) + " java/" + System.getProperty("java.version"));
        channelBuilder.intercept(new ProxyUnavailableInterceptor(rProxyAddress + ":" + rProxyPort));

        // gRPC passes an unresolved target, so the proxy resolves the Qdrant host
        var proxySocket = new InetSocketAddress(rProxyAddress, rProxyPort);
        channelBuilder.proxyDetector(target -> {
            if (!(target instanceof InetSocketAddress targetAddress)) {
                return null;
            }
            var proxied = HttpConnectProxiedSocketAddress.newBuilder()
                .setTargetAddress(targetAddress)
                .setProxyAddress(proxySocket);
            if (rUsername != null) {
                proxied.setUsername(rUsername);
            }
            if (rPassword != null) {
                proxied.setPassword(rPassword);
            }
            return proxied.build();
        });
        return channelBuilder.build();
    }

    /** Names the proxy (address and port only, never credentials) when the channel is UNAVAILABLE. */
    private record ProxyUnavailableInterceptor(String proxy) implements ClientInterceptor {
        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
            return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
                @Override
                public void start(Listener<RespT> responseListener, Metadata headers) {
                    super.start(new ForwardingClientCallListener.SimpleForwardingClientCallListener<>(responseListener) {
                        @Override
                        public void onClose(Status status, Metadata trailers) {
                            if (status.getCode() == Status.Code.UNAVAILABLE) {
                                status = status.augmentDescription("through HTTP proxy " + proxy + ": check that the proxy is reachable, that its credentials are correct, and that it can reach Qdrant");
                            }
                            super.onClose(status, trailers);
                        }
                    }, headers);
                }
            };
        }
    }

    protected static List<Object> renderList(RunContext runContext, Property<List<Object>> property, String name)
        throws IllegalVariableEvaluationException {
        if (property == null) {
            throw new IllegalArgumentException("'" + name + "' is required");
        }
        var rList = runContext.render(property).asList(Object.class);
        if (rList == null) {
            throw new IllegalArgumentException("'" + name + "' is required");
        }
        return rList;
    }

    protected static List<Float> toFiniteFloats(List<Object> values, String name) {
        var result = new ArrayList<Float>(values.size());
        for (var value : values) {
            if (!(value instanceof Number number)) {
                throw new IllegalArgumentException(
                    "'" + name + "' must be a list of numbers, got element: " + value
                );
            }
            var asFloat = number.floatValue();
            if (Float.isNaN(asFloat) || Float.isInfinite(asFloat)) {
                throw new IllegalArgumentException(
                    "'" + name + "' must contain finite numbers only, got element: " + number
                );
            }
            result.add(asFloat);
        }
        return result;
    }

    protected static List<Integer> toSparseIndices(List<Object> values, String name) {
        var result = new ArrayList<Integer>(values.size());
        var seen = new HashSet<Integer>();
        for (var value : values) {
            if (!(value instanceof Number number)) {
                throw new IllegalArgumentException(
                    "'" + name + "' must be a list of numbers, got element: " + value
                );
            }
            var asDouble = number.doubleValue();
            if (Double.isNaN(asDouble) || Double.isInfinite(asDouble)) {
                throw new IllegalArgumentException(
                    "'" + name + "' must contain finite numbers only, got element: " + number
                );
            }
            if (asDouble != Math.rint(asDouble)) {
                throw new IllegalArgumentException(
                    "'" + name + "' must contain whole numbers, got element: " + number
                );
            }
            if (asDouble < 0) {
                throw new IllegalArgumentException(
                    "'" + name + "' must contain non-negative indices, got element: " + number
                );
            }
            if (asDouble > Integer.MAX_VALUE) {
                throw new IllegalArgumentException(
                    "'" + name + "' must contain indices lower than or equal to " + Integer.MAX_VALUE + ", got element: " + number
                );
            }
            var index = (int) asDouble;
            if (!seen.add(index)) {
                throw new IllegalArgumentException(
                    "'" + name + "' must not contain duplicate indices, got index twice: " + index
                );
            }
            result.add(index);
        }
        return result;
    }

    protected static void validateRange(String property, int value, int min, int max) {
        if (value < min || value > max) {
            throw new IllegalArgumentException("'" + property + "' must be between " + min + " and " + max + ", got: " + value);
        }
    }

    private static void ensurePickFirstRegistered() {
        var registry = LoadBalancerRegistry.getDefaultRegistry();
        if (registry.getProvider("pick_first") != null) {
            return;
        }
        try {
            var providerClass = Class.forName(
                "io.grpc.internal.PickFirstLoadBalancerProvider",
                true,
                QdrantConnection.class.getClassLoader()
            );
            registry.register((LoadBalancerProvider) providerClass.getDeclaredConstructor().newInstance());
        } catch (Exception e) {
            org.slf4j.LoggerFactory.getLogger(QdrantConnection.class)
                .warn("Failed to register pick_first gRPC load balancer provider (best-effort fallback covered by META-INF/services)", e);
        }
    }

    public static Common.PointId toPointId(Object id) {
        if (id == null) {
            throw new IllegalArgumentException("Point ID cannot be null");
        }
        if (id instanceof Common.PointId pointId) {
            return pointId;
        }
        if (id instanceof Number number) {
            long val = number.longValue();
            if (val < 0) {
                throw new IllegalArgumentException("Point ID number must be a non-negative unsigned 64-bit integer, got: " + val);
            }
            return PointIdFactory.id(val);
        }
        if (id instanceof UUID uuid) {
            return PointIdFactory.id(uuid);
        }
        String str = id.toString();
        try {
            long val = Long.parseLong(str);
            if (val >= 0) {
                return PointIdFactory.id(val);
            }
        } catch (NumberFormatException ignored) {
        }
        try {
            return PointIdFactory.id(UUID.fromString(str));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid point ID '" + str + "': Qdrant requires an unsigned 64-bit integer or a valid RFC-4122 UUID.", e);
        }
    }

    public static Object fromPointId(Common.PointId pointId) {
        if (pointId == null) {
            return null;
        }
        return switch (pointId.getPointIdOptionsCase()) {
            case NUM -> pointId.getNum();
            case UUID -> pointId.getUuid();
            case POINTIDOPTIONS_NOT_SET -> null;
        };
    }

    public static JsonWithInt.Value toValue(Object obj) {
        if (obj == null) {
            return ValueFactory.nullValue();
        }
        if (obj instanceof Boolean b) {
            return ValueFactory.value(b);
        }
        if (obj instanceof Integer i) {
            return ValueFactory.value((long) i);
        }
        if (obj instanceof Long l) {
            return ValueFactory.value(l);
        }
        if (obj instanceof Short s) {
            return ValueFactory.value((long) s);
        }
        if (obj instanceof Byte b) {
            return ValueFactory.value((long) b);
        }
        if (obj instanceof Float f) {
            return ValueFactory.value((double) f);
        }
        if (obj instanceof Double d) {
            return ValueFactory.value(d);
        }
        if (obj instanceof Number n) {
            return ValueFactory.value(n.doubleValue());
        }
        if (obj instanceof String s) {
            return ValueFactory.value(s);
        }
        if (obj instanceof List<?> list) {
            List<JsonWithInt.Value> values = list.stream().map(QdrantConnection::toValue).toList();
            return ValueFactory.list(values);
        }
        if (obj instanceof Map<?, ?> map) {
            Map<String, JsonWithInt.Value> values = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                values.put(String.valueOf(entry.getKey()), toValue(entry.getValue()));
            }
            return ValueFactory.value(values);
        }
        return ValueFactory.value(obj.toString());
    }

    public static Object fromValue(JsonWithInt.Value value) {
        if (value == null) {
            return null;
        }
        return switch (value.getKindCase()) {
            case NULL_VALUE -> null;
            case BOOL_VALUE -> value.getBoolValue();
            case INTEGER_VALUE -> value.getIntegerValue();
            case DOUBLE_VALUE -> value.getDoubleValue();
            case STRING_VALUE -> value.getStringValue();
            case LIST_VALUE -> value.getListValue().getValuesList().stream()
                .map(QdrantConnection::fromValue)
                .toList();
            case STRUCT_VALUE -> fromPayloadMap(value.getStructValue().getFieldsMap());
            case KIND_NOT_SET -> null;
        };
    }

    public static Map<String, JsonWithInt.Value> toPayloadMap(Map<String, Object> map) {
        if (map == null || map.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, JsonWithInt.Value> result = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : map.entrySet()) {
            result.put(entry.getKey(), toValue(entry.getValue()));
        }
        return result;
    }

    public static Map<String, Object> fromPayloadMap(Map<String, JsonWithInt.Value> map) {
        if (map == null || map.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, Object> result = new LinkedHashMap<>();
        for (Map.Entry<String, JsonWithInt.Value> entry : map.entrySet()) {
            result.put(entry.getKey(), fromValue(entry.getValue()));
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    public static Common.Filter toFilter(Map<String, Object> filterMap) {
        if (filterMap == null || filterMap.isEmpty()) {
            return null;
        }

        Common.Filter.Builder filterBuilder = Common.Filter.newBuilder();

        if (filterMap.containsKey("must") || filterMap.containsKey("should") || filterMap.containsKey("must_not")) {
            if (filterMap.get("must") instanceof List<?> mustList) {
                for (Object item : mustList) {
                    if (item instanceof Map<?, ?> condMap) {
                        filterBuilder.addMust(mapToCondition((Map<String, Object>) condMap));
                    }
                }
            }
            if (filterMap.get("should") instanceof List<?> shouldList) {
                for (Object item : shouldList) {
                    if (item instanceof Map<?, ?> condMap) {
                        filterBuilder.addShould(mapToCondition((Map<String, Object>) condMap));
                    }
                }
            }
            if (filterMap.get("must_not") instanceof List<?> mustNotList) {
                for (Object item : mustNotList) {
                    if (item instanceof Map<?, ?> condMap) {
                        filterBuilder.addMustNot(mapToCondition((Map<String, Object>) condMap));
                    }
                }
            }
        }

        if (filterMap.containsKey("range") && filterMap.get("range") instanceof Map<?, ?> rangeFieldMap) {
            for (Map.Entry<?, ?> rEntry : rangeFieldMap.entrySet()) {
                var rKey = String.valueOf(rEntry.getKey());
                if (rEntry.getValue() instanceof Map<?, ?> rMap) {
                    Common.Range.Builder rb = Common.Range.newBuilder();
                    if (rMap.get("gte") instanceof Number n) rb.setGte(n.doubleValue());
                    if (rMap.get("gt") instanceof Number n) rb.setGt(n.doubleValue());
                    if (rMap.get("lte") instanceof Number n) rb.setLte(n.doubleValue());
                    if (rMap.get("lt") instanceof Number n) rb.setLt(n.doubleValue());
                    filterBuilder.addMust(ConditionFactory.range(rKey, rb.build()));
                }
            }
        }

        for (Map.Entry<String, Object> entry : filterMap.entrySet()) {
            if ("range".equals(entry.getKey()) || "must".equals(entry.getKey()) || "should".equals(entry.getKey()) || "must_not".equals(entry.getKey())) {
                continue;
            }
            filterBuilder.addMust(toSingleCondition(entry.getKey(), entry.getValue()));
        }
        return filterBuilder.build();
    }

    @SuppressWarnings("unchecked")
    private static Common.Condition mapToCondition(Map<String, Object> map) {
        if (map.containsKey("key")) {
            String key = (String) map.get("key");
            if (map.containsKey("range")) {
                return toSingleCondition(key, map.get("range"));
            }
            if (map.containsKey("match")) {
                Object match = map.get("match");
                if (match instanceof Map<?, ?> matchMap && matchMap.containsKey("value")) {
                    return toSingleCondition(key, matchMap.get("value"));
                }
                return toSingleCondition(key, match);
            }
            if (map.containsKey("text")) {
                return ConditionFactory.matchText(key, map.get("text").toString());
            }
            if (map.containsKey("value")) {
                return toSingleCondition(key, map.get("value"));
            }
            if (map.containsKey("any")) {
                return toSingleCondition(key, Map.of("any", map.get("any")));
            }
            if (map.containsKey("except")) {
                return toSingleCondition(key, Map.of("except", map.get("except")));
            }
            if (map.containsKey("is_empty") || map.containsKey("is_null")) {
                return toSingleCondition(key, map);
            }
        }
        if (!map.isEmpty()) {
            var firstEntry = map.entrySet().iterator().next();
            return toSingleCondition(firstEntry.getKey(), firstEntry.getValue());
        }
        throw new IllegalArgumentException("Condition map cannot be empty");
    }

    private static Common.Condition toSingleCondition(String key, Object val) {
        if ("has_id".equalsIgnoreCase(key) || "id".equalsIgnoreCase(key)) {
            if (val instanceof List<?> idList) {
                List<Common.PointId> pids = idList.stream().map(QdrantConnection::toPointId).toList();
                return ConditionFactory.hasId(pids);
            } else if (val != null) {
                return ConditionFactory.hasId(toPointId(val));
            }
        }
        if (val instanceof Boolean b) {
            return ConditionFactory.match(key, b);
        } else if (val instanceof Integer i) {
            return ConditionFactory.match(key, (long) i);
        } else if (val instanceof Long l) {
            return ConditionFactory.match(key, l);
        } else if (val instanceof String s) {
            return ConditionFactory.matchKeyword(key, s);
        } else if (val instanceof List<?> list) {
            if (!list.isEmpty() && list.getFirst() instanceof Number) {
                List<Long> longs = list.stream().map(n -> ((Number) n).longValue()).toList();
                return ConditionFactory.matchValues(key, longs);
            } else {
                List<String> strings = list.stream().map(Object::toString).toList();
                return ConditionFactory.matchKeywords(key, strings);
            }
        } else if (val instanceof Map<?, ?> map) {
            if (map.containsKey("gte") || map.containsKey("gt") || map.containsKey("lte") || map.containsKey("lt")) {
                Common.Range.Builder rb = Common.Range.newBuilder();
                if (map.get("gte") instanceof Number n) rb.setGte(n.doubleValue());
                if (map.get("gt") instanceof Number n) rb.setGt(n.doubleValue());
                if (map.get("lte") instanceof Number n) rb.setLte(n.doubleValue());
                if (map.get("lt") instanceof Number n) rb.setLt(n.doubleValue());
                return ConditionFactory.range(key, rb.build());
            }
            if (map.containsKey("text")) {
                return ConditionFactory.matchText(key, map.get("text").toString());
            }
            if (map.containsKey("value")) {
                return toSingleCondition(key, map.get("value"));
            }
            if (map.containsKey("any") && map.get("any") instanceof List<?> list) {
                if (!list.isEmpty() && list.getFirst() instanceof Number) {
                    List<Long> longs = list.stream().map(n -> ((Number) n).longValue()).toList();
                    return ConditionFactory.matchValues(key, longs);
                } else {
                    List<String> strings = list.stream().map(Object::toString).toList();
                    return ConditionFactory.matchKeywords(key, strings);
                }
            }
            if (map.containsKey("except") && map.get("except") instanceof List<?> list) {
                if (!list.isEmpty() && list.getFirst() instanceof Number) {
                    List<Long> longs = list.stream().map(n -> ((Number) n).longValue()).toList();
                    return ConditionFactory.matchExceptValues(key, longs);
                } else {
                    List<String> strings = list.stream().map(Object::toString).toList();
                    return ConditionFactory.matchExceptKeywords(key, strings);
                }
            }
            if (Boolean.TRUE.equals(map.get("is_empty"))) {
                return ConditionFactory.isEmpty(key);
            }
            if (Boolean.TRUE.equals(map.get("is_null"))) {
                return ConditionFactory.isNull(key);
            }
            throw new IllegalArgumentException("Unsupported filter condition for key '" + key + "': " + map);
        } else if (val == null) {
            return ConditionFactory.isNull(key);
        } else {
            return ConditionFactory.matchKeyword(key, val.toString());
        }
    }

    public static URI store(RunContext runContext, List<Map<String, Object>> rows) throws IOException {
        File tempFile = runContext.workingDir().createTempFile(".ion").toFile();
        try (OutputStream output = new FileOutputStream(tempFile)) {
            FileSerde.writeAll(output, Flux.fromIterable(rows)).block();
            output.flush();
        }
        return runContext.storage().putFile(tempFile);
    }

    public static <T> FetchOutput buildFetchOutput(
        RunContext runContext,
        FetchType fetchType,
        List<T> items,
        Function<T, Map<String, Object>> mapper
    ) throws IOException {
        FetchOutput.FetchOutputBuilder builder = FetchOutput.builder();
        return switch (fetchType) {
            case FETCH_ONE -> builder
                .size(items.isEmpty() ? 0L : 1L)
                .row(items.isEmpty() ? null : mapper.apply(items.getFirst()))
                .build();
            case FETCH -> {
                List<Object> rows = new ArrayList<>(items.size());
                for (T item : items) {
                    rows.add(mapper.apply(item));
                }
                yield builder
                    .size((long) rows.size())
                    .rows(rows)
                    .build();
            }
            case STORE -> {
                File tempFile = runContext.workingDir().createTempFile(".ion").toFile();
                try (OutputStream output = new BufferedOutputStream(new FileOutputStream(tempFile))) {
                    for (T item : items) {
                        FileSerde.write(output, mapper.apply(item));
                    }
                    output.flush();
                }
                yield builder
                    .size((long) items.size())
                    .uri(runContext.storage().putFile(tempFile))
                    .build();
            }
            default -> builder
                .size((long) items.size())
                .build();
        };
    }

    public static FetchOutput buildFetchOutput(RunContext runContext, FetchType fetchType, List<Map<String, Object>> rows) throws IOException {
        return buildFetchOutput(runContext, fetchType, rows, Function.identity());
    }

    public static List<Float> extractVectorData(Points.VectorOutput vector) {
        if (vector == null) {
            return Collections.emptyList();
        }
        if (vector.hasDense()) {
            return vector.getDense().getDataList();
        }
        if (vector.getDataCount() > 0) {
            return vector.getDataList();
        }
        return Collections.emptyList();
    }

    protected static Map<String, Object> mapScoredPoint(Points.ScoredPoint scoredPoint) {
        var map = new LinkedHashMap<String, Object>();
        map.put("id", fromPointId(scoredPoint.getId()));
        map.put("score", scoredPoint.getScore());
        map.put("version", scoredPoint.getVersion());
        if (scoredPoint.getPayloadCount() > 0) {
            map.put("payload", fromPayloadMap(scoredPoint.getPayloadMap()));
        }
        if (scoredPoint.hasVectors()) {
            var vector = fromVectorsOutput(scoredPoint.getVectors());
            if (vector != null) {
                map.put("vector", vector);
            }
        }
        return map;
    }

    public static Object fromVectorsOutput(Points.VectorsOutput vectorsOutput) {
        if (vectorsOutput == null) {
            return null;
        }
        if (vectorsOutput.hasVector()) {
            return extractVectorData(vectorsOutput.getVector());
        }
        if (vectorsOutput.hasVectors()) {
            Map<String, Object> map = new LinkedHashMap<>();
            for (Map.Entry<String, Points.VectorOutput> entry : vectorsOutput.getVectors().getVectorsMap().entrySet()) {
                map.put(entry.getKey(), extractVectorData(entry.getValue()));
            }
            return map;
        }
        return null;
    }
}
