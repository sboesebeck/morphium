package de.caluga.test.morphium.testutil.proxy;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/**
 * One TCP proxy per member of a replica set which loses replies on demand (#568): the request of a write is forwarded, and when the server's
 * answer arrives - the write is applied then - it is thrown away and the connection closed. The hello answers are rewritten so that a driver
 * only ever learns the addresses of the proxies. Every write command which passes is recorded.
 */
public class ReplyDroppingProxy implements AutoCloseable {

    private static final List<String> WRITES = List.of("insert", "update", "delete", "findAndModify");

    /** the write commands which went through, in the order they arrived */
    public final List<Map<String, Object>> writes = new CopyOnWriteArrayList<>();
    public final AtomicInteger dropped = new AtomicInteger();

    private final Map<String, String> backendToProxy = new LinkedHashMap<>();
    private final List<ServerSocket> listeners = new ArrayList<>();
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private volatile BiPredicate<String, Map<String, Object>> dropRule = (command, doc) -> false;
    private volatile Integer maxWriteBatchSize;
    private volatile boolean running = true;

    /** @param seed "host:port" of any member; the proxy covers all members its hello names */
    public ReplyDroppingProxy(String seed) throws IOException {
        Map<String, Object> hello = hello(seed);
        List<String> members = new ArrayList<>();

        for (String key : List.of("hosts", "passives", "arbiters")) {
            if (hello.get(key) instanceof List<?> l) {
                l.forEach(m -> members.add(String.valueOf(m)));
            }
        }

        if (members.isEmpty()) {
            members.add(seed);
        }

        for (String member : members) {
            ServerSocket ss = new ServerSocket();
            ss.bind(new InetSocketAddress("127.0.0.1", 0));
            listeners.add(ss);
            backendToProxy.put(member, "127.0.0.1:" + ss.getLocalPort());
            daemon(() -> accept(ss, member));
        }
    }

    /** the proxy addresses, data bearing members first */
    public List<String> addresses() {
        return List.copyOf(backendToProxy.values());
    }

    /** asked for every write command with its name and content, true loses its reply */
    public void dropWhen(BiPredicate<String, Map<String, Object>> rule) {
        dropRule = rule;
    }

    public void dropNext(String command, int count) {
        AtomicInteger left = new AtomicInteger(count);
        dropWhen((name, doc) -> name.equals(command) && left.getAndDecrement() > 0);
    }

    /** makes the driver split bulk writes early */
    public void setMaxWriteBatchSize(int size) {
        maxWriteBatchSize = size;
    }

    private static Map<String, Object> hello(String address) throws IOException {
        String[] a = address.split(":");

        try (Socket s = new Socket(a[0], Integer.parseInt(a[1]))) {
            OpMsg msg = new OpMsg();
            msg.setMessageId(1);
            msg.setFirstDoc(Doc.of("hello", 1, "$db", "admin"));
            s.getOutputStream().write(msg.bytes());
            s.getOutputStream().flush();
            return ((OpMsg) parse(readFrame(new DataInputStream(s.getInputStream())))).getFirstDoc();
        }
    }

    private static void daemon(Runnable r) {
        Thread t = new Thread(r, "reply-dropping-proxy");
        t.setDaemon(true);
        t.start();
    }

    private static byte[] readFrame(DataInputStream in) throws IOException {
        byte[] header = new byte[16];
        in.readFully(header);
        int size = WireProtocolMessage.readInt(header, 0);
        byte[] frame = java.util.Arrays.copyOf(header, size);
        in.readFully(frame, 16, size - 16);
        return frame;
    }

    private static WireProtocolMessage parse(byte[] frame) throws IOException {
        try {
            return WireProtocolMessage.parseFromStream(new ByteArrayInputStream(frame));
        } catch (Exception e) {
            throw new IOException("unreadable frame", e);
        }
    }

    private void accept(ServerSocket ss, String member) {
        while (running) {
            try {
                Socket client = ss.accept();
                String[] a = member.split(":");
                Socket server = new Socket(a[0], Integer.parseInt(a[1]));
                sockets.add(client);
                sockets.add(server);
                Set<Integer> lose = ConcurrentHashMap.newKeySet();
                daemon(() -> requests(client, server, lose));
                daemon(() -> replies(server, client, lose));
            } catch (IOException e) {
                if (!running) {
                    return;
                }
            }
        }
    }

    private void requests(Socket client, Socket server, Set<Integer> lose) {
        try {
            DataInputStream in = new DataInputStream(client.getInputStream());

            while (running) {
                byte[] frame = readFrame(in);

                if (parse(frame) instanceof OpMsg request && request.getFirstDoc() != null) {
                    Map<String, Object> doc = request.getFirstDoc();
                    // the command is the first key: a findAndModify has an "update", too
                    String command = doc.keySet().iterator().next();

                    if (WRITES.contains(command)) {
                        writes.add(doc);

                        if (dropRule.test(command, doc)) {
                            lose.add(request.getMessageId());
                        }
                    }
                }

                server.getOutputStream().write(frame);
                server.getOutputStream().flush();
            }
        } catch (IOException e) {
            // one side is gone
        } finally {
            close(client, server);
        }
    }

    private void replies(Socket server, Socket client, Set<Integer> lose) {
        try {
            DataInputStream in = new DataInputStream(server.getInputStream());

            while (running) {
                byte[] frame = readFrame(in);

                if (lose.contains(WireProtocolMessage.readInt(frame, 8))) {
                    dropped.incrementAndGet();
                    return;
                }

                if (parse(frame) instanceof OpMsg reply && reply.getFirstDoc() != null && reply.getFirstDoc().containsKey("maxWireVersion")) {
                    rewrite(reply.getFirstDoc());
                    frame = reply.bytes();
                }

                client.getOutputStream().write(frame);
                client.getOutputStream().flush();
            }
        } catch (IOException e) {
            // one side is gone
        } finally {
            close(client, server);
        }
    }

    private void rewrite(Map<String, Object> hello) {
        for (String key : List.of("me", "primary")) {
            if (hello.get(key) instanceof String address) {
                hello.put(key, backendToProxy.getOrDefault(address, address));
            }
        }

        for (String key : List.of("hosts", "passives", "arbiters")) {
            if (hello.get(key) instanceof List<?> l) {
                hello.put(key, l.stream().map(a -> backendToProxy.getOrDefault(String.valueOf(a), String.valueOf(a))).toList());
            }
        }

        if (maxWriteBatchSize != null) {
            hello.put("maxWriteBatchSize", maxWriteBatchSize);
        }
    }

    private void close(Socket... all) {
        for (Socket s : all) {
            try {
                s.close();
            } catch (IOException ignored) {
                // closed already
            }

            sockets.remove(s);
        }
    }

    @Override
    public void close() {
        running = false;
        listeners.forEach(l -> {
            try {
                l.close();
            } catch (IOException ignored) {
                // closed already
            }
        });
        close(sockets.toArray(new Socket[0]));
    }
}
