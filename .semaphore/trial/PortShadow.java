import java.net.*;
import java.nio.channels.*;
import java.util.*;

/** Trial only: can a wildcard and a loopback listener get the same port from the OS? */
public class PortShadow {
    static final int HELD = 1000, BINDS = 60000;

    public static void main(String[] a) throws Exception {
        for (boolean wildcardFirst : new boolean[] {true, false}) {
            for (String options : List.of("none", "reuseaddr", "reuseport")) {
                run(wildcardFirst, options);
            }
        }
    }

    static ServerSocketChannel open(boolean wildcard, String options) throws Exception {
        ServerSocketChannel s;
        if (wildcard) {
            s = ServerSocketChannel.open();
            s.bind(new InetSocketAddress(0));
        } else {
            s = ServerSocketChannel.open(StandardProtocolFamily.INET);
            s.setOption(StandardSocketOptions.SO_REUSEADDR, !options.equals("none"));
            if (options.equals("reuseport")) {
                s.setOption(StandardSocketOptions.SO_REUSEPORT, true);
            }
            s.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0));
        }
        s.configureBlocking(false);
        return s;
    }

    static void run(boolean wildcardFirst, String options) throws Exception {
        Map<Integer, ServerSocketChannel> held = new HashMap<>();
        Set<Integer> seen = new HashSet<>();
        int shared = 0, checked = 0, toLoopback = 0, wraps = 0, previous = 0, done = 0;
        String failure = "";
        try {
            for (int i = 0; i < HELD; i++) {
                ServerSocketChannel s = open(wildcardFirst, options);
                held.put(s.socket().getLocalPort(), s);
            }
            for (; done < BINDS; done++) {
                // Closed at once: the ports must come round again.
                try (ServerSocketChannel s = open(!wildcardFirst, options)) {
                    int port = s.socket().getLocalPort();
                    seen.add(port);
                    if (port < previous) {
                        wraps++;
                    }
                    previous = port;
                    ServerSocketChannel first = held.get(port);
                    if (first == null) {
                        continue;
                    }
                    shared++;
                    if (checked < 50) {
                        checked++;
                        ServerSocketChannel loopback = wildcardFirst ? s : first;
                        try (SocketChannel c = SocketChannel.open(new InetSocketAddress("127.0.0.1", port))) {
                            Thread.sleep(5);
                            SocketChannel other = loopback.accept();
                            if (other != null) {
                                toLoopback++;
                                other.close();
                            }
                        }
                    }
                }
            }
        } catch (Exception e) {
            failure = " " + e;
        } finally {
            for (var s : held.values()) s.close();
        }
        System.out.printf("PORTS first=%s loopback=%s: shared=%d of %d, to the loopback listener=%d of %d,"
                + " distinct=%d decreases=%d%s%n", wildcardFirst ? "wildcard" : "loopback", options,
                shared, done, toLoopback, checked, seen.size(), wraps, failure);
    }
}
