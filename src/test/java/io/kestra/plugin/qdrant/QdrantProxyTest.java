package io.kestra.plugin.qdrant;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.qdrant.client.grpc.Collections.Distance;
import io.qdrant.client.grpc.Collections.VectorParams;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertThrows;

class QdrantProxyTest extends QdrantTest {

    /** Minimal HTTP CONNECT proxy: answers 407 until the expected Proxy-Authorization arrives, then relays bytes. */
    private static final class ConnectProxy implements AutoCloseable {
        final ServerSocket server;
        final List<String> connectLines = new CopyOnWriteArrayList<>();
        final List<String> authHeaders = new CopyOnWriteArrayList<>();
        final List<Integer> statuses = new CopyOnWriteArrayList<>();
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();
        private final String expectedAuth;

        ConnectProxy(String user, String password) throws IOException {
            this.expectedAuth = "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
            this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            var acceptor = new Thread(() ->
            {
                while (!server.isClosed()) {
                    try {
                        var client = server.accept();
                        sockets.add(client);
                        var handler = new Thread(() -> handle(client));
                        handler.setDaemon(true);
                        handler.start();
                    } catch (IOException e) {
                        return;
                    }
                }
            });
            acceptor.setDaemon(true);
            acceptor.start();
        }

        int port() {
            return server.getLocalPort();
        }

        private void handle(Socket client) {
            try (client) {
                var in = client.getInputStream();
                var out = client.getOutputStream();
                var head = readHead(in);
                var lines = head.split("\r\n");
                connectLines.add(lines[0]);
                String auth = null;
                for (var line : lines) {
                    if (line.toLowerCase().startsWith("proxy-authorization:")) {
                        auth = line.substring(line.indexOf(':') + 1).trim();
                    }
                }
                authHeaders.add(String.valueOf(auth));
                if (!expectedAuth.equals(auth)) {
                    statuses.add(407);
                    out.write("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"x\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.UTF_8));
                    out.flush();
                    return;
                }
                statuses.add(200);
                var target = lines[0].split(" ")[1];
                var idx = target.lastIndexOf(':');
                try (var upstream = new Socket(target.substring(0, idx), Integer.parseInt(target.substring(idx + 1)))) {
                    sockets.add(upstream);
                    out.write("HTTP/1.1 200 Connection established\r\n\r\n".getBytes(StandardCharsets.UTF_8));
                    out.flush();
                    var pipe = new Thread(() ->
                    {
                        try {
                            upstream.getInputStream().transferTo(out);
                        } catch (IOException ignored) {
                        }
                    });
                    pipe.setDaemon(true);
                    pipe.start();
                    in.transferTo(upstream.getOutputStream());
                }
            } catch (IOException ignored) {
            }
        }

        private static String readHead(InputStream in) throws IOException {
            var buf = new ByteArrayOutputStream();
            int b;
            while ((b = in.read()) != -1) {
                buf.write(b);
                var s = buf.size();
                if (s >= 4) {
                    var bytes = buf.toByteArray();
                    if (bytes[s - 4] == '\r' && bytes[s - 3] == '\n' && bytes[s - 2] == '\r' && bytes[s - 1] == '\n') {
                        break;
                    }
                }
            }
            return buf.toString(StandardCharsets.UTF_8);
        }

        @Override
        public void close() throws IOException {
            server.close();
            for (var socket : sockets) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                }
            }
        }
    }

    private CollectionInfo task(ProxyConfiguration proxy) {
        return CollectionInfo.builder()
            .host(Property.ofValue(host == null ? "localhost" : host))
            .port(Property.ofValue(port == 0 ? 6334 : port))
            .collectionName(Property.ofValue(collectionName))
            .proxy(proxy)
            .build();
    }

    private static ProxyConfiguration http(int proxyPort, String password) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(proxyPort))
            .username(Property.ofValue("kestra"))
            .password(Property.ofValue(password))
            .build();
    }

    @Test
    void shouldTunnelThroughAuthenticatedProxy() throws Exception {
        Assumptions.assumeTrue(isQdrantAvailable());
        try (var proxy = new ConnectProxy("kestra", "s3cret")) {
            var task = task(http(proxy.port(), "s3cret"));
            var runContext = runContextFactory.of();
            try (var client = task.buildClient(runContext)) {
                client.createCollectionAsync(collectionName, VectorParams.newBuilder()
                    .setSize(DIMENSION).setDistance(Distance.Cosine).build()).get();
            }

            var output = task.run(runContext);

            assertThat(output.getCollectionName(), is(collectionName));
            assertThat(proxy.statuses.contains(200), is(true));
            assertThat(proxy.connectLines.getFirst(), is("CONNECT " + host + ":" + port + " HTTP/1.1"));
            assertThat(proxy.authHeaders.getFirst(), containsString("Basic "));
        }
    }

    /** Whole cause chain, with each throwable's toString, as Kestra would log it. */
    private static String chain(Throwable t) {
        var sb = new StringBuilder();
        for (var c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            sb.append(c).append('\n');
        }
        return sb.toString();
    }

    private static StatusRuntimeException statusIn(Throwable t) {
        for (var c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            if (c instanceof StatusRuntimeException sre) {
                return sre;
            }
        }
        return null;
    }

    @Test
    void shouldFailWithWrongProxyPassword() throws Exception {
        Assumptions.assumeTrue(isQdrantAvailable());
        var wrong = "wrong-pwd-" + UUID.randomUUID();
        try (var proxy = new ConnectProxy("kestra", "s3cret")) {
            var task = task(http(proxy.port(), wrong));

            var ex = assertThrows(Exception.class, () -> task.run(runContextFactory.of()));

            assertThat(proxy.statuses.getFirst(), is(407));
            var sre = statusIn(ex);
            assertThat(sre == null ? null : sre.getStatus().getCode(), is(Status.Code.UNAVAILABLE));
            assertThat(chain(ex), not(containsString(wrong)));
            assertThat(chain(ex), not(containsString("s3cret")));
            assertThat(chain(ex), not(containsString(Base64.getEncoder().encodeToString(("kestra:" + wrong).getBytes(StandardCharsets.UTF_8)))));
        }
    }

    @Test
    void shouldNameProxyWhenUnreachable() throws Exception {
        int closedPort;
        try (var s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            closedPort = s.getLocalPort();
        }
        var password = "pwd-" + UUID.randomUUID();
        var task = task(http(closedPort, password));

        Throwable ex;
        try (var client = task.buildClient(runContextFactory.of())) {
            ex = assertThrows(Exception.class, () -> client.listCollectionsAsync().get());
        }

        var sre = statusIn(ex);
        assertThat(sre == null ? null : sre.getStatus().getCode(), is(Status.Code.UNAVAILABLE));
        assertThat(chain(ex), containsString("through HTTP proxy 127.0.0.1:" + closedPort));
        assertThat(chain(ex), not(containsString(password)));
        assertThat(chain(ex), containsString("that its credentials are correct, and that it can reach Qdrant"));
    }

    @Test
    void shouldIgnoreProxyWithBlankAddress() throws Exception {
        Assumptions.assumeTrue(isQdrantAvailable());
        try (var proxy = new ConnectProxy("kestra", "s3cret")) {
            var blank = ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.HTTP))
                .address(Property.ofValue("  "))
                .port(Property.ofValue(proxy.port()))
                .build();
            try (var client = task(blank).buildClient(runContextFactory.of())) {
                client.listCollectionsAsync().get();
            }
            assertThat(proxy.connectLines, is(empty()));
        }
    }

    @Test
    void shouldRejectSocks() {
        var proxy = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.SOCKS)).address(Property.ofValue("127.0.0.1")).port(Property.ofValue(1080)).build();
        var ex = assertThrows(IllegalArgumentException.class, () -> task(proxy).buildClient(runContextFactory.of()));
        assertThat(ex.getMessage(), containsString("SOCKS is not supported"));
    }

    @Test
    void shouldRejectAddressWithoutType() {
        var proxy = ProxyConfiguration.builder().address(Property.ofValue("127.0.0.1")).port(Property.ofValue(3128)).build();
        var ex = assertThrows(IllegalArgumentException.class, () -> task(proxy).buildClient(runContextFactory.of()));
        assertThat(ex.getMessage(), containsString("'proxy.type' must be HTTP"));
    }

    @Test
    void shouldRejectAddressWithoutPort() {
        var proxy = ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).address(Property.ofValue("127.0.0.1")).build();
        var ex = assertThrows(IllegalArgumentException.class, () -> task(proxy).buildClient(runContextFactory.of()));
        assertThat(ex.getMessage(), containsString("'proxy.port' is required"));
    }

    @Test
    void shouldNotExposePasswordInToString() {
        assertThat(task(http(3128, "s3cret-pwd")).toString(), not(containsString("s3cret-pwd")));
    }
}
