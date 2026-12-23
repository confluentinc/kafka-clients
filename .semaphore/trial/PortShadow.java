import java.net.*;
import java.nio.channels.*;
import java.util.*;

/** Trial only: can a loopback listener get the port of a wildcard one? */
public class PortShadow {
    public static void main(String[] a) throws Exception {
        for (String holder : List.of("wildcard", "loopback")) {
            for (String options : List.of("none", "reuseaddr", "reuseport")) {
                run(holder, options);
            }
        }
        for (String options : List.of("none", "reuseaddr", "reuseport")) {
            loopbackFirst(options);
        }
    }

    /** The other order: the loopback listeners are there when the wildcard ones ask for a port. */
    static void loopbackFirst(String options) throws Exception {
        Map<Integer, ServerSocketChannel> loopback = new HashMap<>();
        List<ServerSocketChannel> wildcard = new ArrayList<>();
        try {
            for (int i = 0; i < 1000; i++) {
                ServerSocketChannel s = ServerSocketChannel.open(StandardProtocolFamily.INET);
                s.setOption(StandardSocketOptions.SO_REUSEADDR, !options.equals("none"));
                if (options.equals("reuseport")) {
                    s.setOption(StandardSocketOptions.SO_REUSEPORT, true);
                }
                s.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0));
                s.configureBlocking(false);
                loopback.put(s.socket().getLocalPort(), s);
            }
            int shared = 0, stolen = 0;
            for (int i = 0; i < 3000; i++) {
                ServerSocketChannel s = ServerSocketChannel.open();
                s.bind(new InetSocketAddress(0));
                s.configureBlocking(false);
                wildcard.add(s);
                int port = s.socket().getLocalPort();
                ServerSocketChannel first = loopback.get(port);
                if (first != null) {
                    shared++;
                    try (SocketChannel c = SocketChannel.open(new InetSocketAddress("127.0.0.1", port))) {
                        Thread.sleep(5);
                        SocketChannel other = first.accept();
                        if (other != null) {
                            stolen++;
                            other.close();
                        }
                    }
                }
            }
            System.out.printf("PORTS loopback first=%s: shared=%d stolen=%d of 3000%n", options, shared, stolen);
        } catch (Exception e) {
            System.out.printf("PORTS loopback first=%s: %s after %d%n", options, e, wildcard.size());
        } finally {
            for (var s : loopback.values()) s.close();
            for (var s : wildcard) s.close();
        }
    }

    static void run(String holder, String options) throws Exception {
        Map<Integer, ServerSocketChannel> held = new HashMap<>();
        List<ServerSocketChannel> others = new ArrayList<>();
        try {
            for (int i = 0; i < 1000; i++) {
                ServerSocketChannel s = ServerSocketChannel.open();
                s.bind(holder.equals("wildcard") ? new InetSocketAddress(0)
                        : new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
                s.configureBlocking(false);
                held.put(s.socket().getLocalPort(), s);
            }
            int shared = 0, stolen = 0;
            for (int i = 0; i < 3000; i++) {
                ServerSocketChannel s = ServerSocketChannel.open(StandardProtocolFamily.INET);
                s.setOption(StandardSocketOptions.SO_REUSEADDR, !options.equals("none"));
                if (options.equals("reuseport")) {
                    s.setOption(StandardSocketOptions.SO_REUSEPORT, true);
                }
                s.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0));
                s.configureBlocking(false);
                others.add(s);
                int port = s.socket().getLocalPort();
                if (held.containsKey(port)) {
                    shared++;
                    try (SocketChannel c = SocketChannel.open(new InetSocketAddress("127.0.0.1", port))) {
                        Thread.sleep(5);
                        SocketChannel other = s.accept();
                        if (other != null) {
                            stolen++;
                            other.close();
                        }
                    }
                }
            }
            System.out.printf("PORTS held=%s other=%s: shared=%d stolen=%d of 3000%n", holder, options, shared, stolen);
        } catch (Exception e) {
            System.out.printf("PORTS held=%s other=%s: %s after %d%n", holder, options, e, others.size());
        } finally {
            for (var s : held.values()) s.close();
            for (var s : others) s.close();
        }
    }
}
