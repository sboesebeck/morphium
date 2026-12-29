package de.caluga.morphium.driver;/**
 * Created by stephan on 27.10.15.
 */

import org.bson.types.ObjectId;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.net.NetworkInterface;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.Date;
import java.util.Enumeration;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Morphium representation of an ID. similar to BSON ID
 **/
@SuppressWarnings("SameParameterValue")
public class MorphiumId implements Comparable<MorphiumId>, Serializable {

    /** the value the class had without this field up to 7.0, ids that were serialized by Java stay readable */
    private static final long serialVersionUID = 1236104675733337006L;

    /**
     * What makes the ids of this process differ from those of any other one. Determined with the first id and not in the static
     * initializer: Quarkus runs that one while it builds a native image, and all processes started from the image would create the
     * same ids (same machine, same start of the counter, and the process id is 1 in every container).
     */
    private static volatile Origin origin;

    private record Origin(int machineId, short pid, AtomicInteger counter) {
    }

    private final short pid;
    private final int counter;
    private final int timestamp;
    private final int machineId;

    public MorphiumId() {
        this((Date) null);
    }

    public MorphiumId(Date date) {

        Origin o = origin();
        pid = o.pid();
        counter = o.counter().getAndIncrement() & 0x00ffffff;
        machineId = o.machineId();

        long time = date == null ? System.currentTimeMillis() : date.getTime();
        timestamp = (int) (time / 1000);
    }

    public MorphiumId(String hexString) {
        this(hexToByte(hexString.toLowerCase()));
    }

    public MorphiumId(ObjectId id){
        this(id.toByteArray());
    }

    public MorphiumId(byte[] bytes) {
        this(bytes, 0);
    }

    public MorphiumId(byte[] bytes, int idx) {
        if (bytes == null) {
            throw new IllegalArgumentException();
        } else if (idx + 12 > bytes.length) {
            throw new IllegalArgumentException("not enough data, 12 bytes needed");
        } else {
            this.timestamp = readInt(bytes, idx, 4);
            this.machineId = readInt(bytes, idx + 4, 3);
            this.pid = (short) readInt(bytes, idx + 7, 2);
            this.counter = readInt(bytes, idx + 9, 3);
        }
    }

    private static byte[] hexToByte(String s) {
        if (s == null || s.length() != 24 || s.matches("[g-zG-Z]")) {
            throw new IllegalArgumentException("no hex string: " + s);
        } else {
            byte[] b = new byte[12];

            for (int i = 0; i < b.length; ++i) {
                b[i] = (byte) Integer.parseInt(s.substring(i * 2, i * 2 + 2), 16);
            }

            return b;
        }
    }

    private static Origin origin() {
        Origin known = origin;

        return known != null ? known : createOrigin();
    }

    private static synchronized Origin createOrigin() {
        if (origin != null) {
            return origin;
        }

        Origin created = new Origin(createMachineId(), createPID(), new AtomicInteger(new SecureRandom().nextInt()));

        // an id that is created while a native image is built must not leave its origin in the image
        if (!"buildtime".equals(System.getProperty("org.graalvm.nativeimage.imagecode"))) {
            origin = created;
        }

        return created;
    }

    private static short createPID() {
        short processId;
        try {
            String pName = java.lang.management.ManagementFactory.getRuntimeMXBean().getName();
            if (pName.contains("@")) {
                processId = (short) Integer.parseInt(pName.substring(0, pName.indexOf('@')));
            } else {
                processId = (short) pName.hashCode();
            }
        } catch (Throwable t) {
            LoggerFactory.getLogger(MorphiumId.class).error("could not get processID - using random fallback");
            processId = (short) new SecureRandom().nextInt();
        }
        return processId;
    }

    private static int createMachineId() {
        int machineId = 0;
        try {
            Enumeration<NetworkInterface> e = NetworkInterface.getNetworkInterfaces();
            StringBuilder b = new StringBuilder();

            while (e.hasMoreElements()) {
                NetworkInterface ni = e.nextElement();
                byte[] hwAdress = ni.getHardwareAddress();
                if (hwAdress != null) {
                    ByteBuffer buf = ByteBuffer.wrap(hwAdress);
                    try {
                        b.append(buf.getChar());
                        b.append(buf.getChar());
                        b.append(buf.getChar());
                    } catch (BufferUnderflowException shortHardwareAddressException) {
                        //cannot be
                    }
                }
            }
            machineId = b.toString().hashCode();
        } catch (Throwable t) {
            LoggerFactory.getLogger(MorphiumId.class).error("error accessing nics to create machine identifier... using fallback", t);
        }

        if (machineId == 0) {
            machineId = (new SecureRandom().nextInt());
        }

        machineId = machineId & 0x00ffffff;
        return machineId;
    }

    private int readInt(byte[] bytes, int idx, int len) {
        switch (len) {
            case 4:
                return bytes[idx] << 24 | (bytes[idx + 1] & 0xFF) << 16 | (bytes[idx + 2] & 0xFF) << 8 | (bytes[idx + 3] & 0xFF);
            case 3:
                return (bytes[idx] & 0xFF) << 16 | (bytes[idx + 1] & 0xFF) << 8 | (bytes[idx + 2] & 0xFF);
            case 2:
                return (bytes[idx] & 0xFF) << 8 | (bytes[idx + 1] & 0xFF);
            default:
                return 0;
        }

    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null) {
            return false;
        }
        if (o.getClass() != this.getClass()) {
            return false;
        }

        MorphiumId morphiumId = (MorphiumId) o;

        return machineId == morphiumId.machineId && pid == morphiumId.pid && counter == morphiumId.counter && timestamp == morphiumId.timestamp;

    }

    @Override
    public int hashCode() {
        int result = machineId;
        result = 31 * result + (int) pid;
        result = 31 * result + counter;
        result = 31 * result + timestamp;
        return result;
    }

    private void storeInt(byte[] arr, int offset, int val) {
        for (int i = 0; i < 4; i++) arr[i + offset] = ((byte) ((val >> ((7 - i) * 8)) & 0xff));
    }

    private void storeShort(byte[] arr, int offset, int val) {
        arr[offset] = ((byte) ((val >> 8) & 0xff));
        arr[offset + 1] = ((byte) ((val) & 0xff));
    }

    private void storeInt3Byte(byte[] arr, int offset, int val) {
        arr[offset] = ((byte) ((val >> 16) & 0xff));
        arr[offset + 1] = ((byte) ((val >> 8) & 0xff));
        arr[offset + 2] = ((byte) ((val) & 0xff));
    }

    public byte[] getBytes() {
        byte[] bytes = new byte[12];
        storeInt(bytes, 0, timestamp);
        storeInt3Byte(bytes, 4, machineId);
        storeShort(bytes, 7, pid);
        storeInt3Byte(bytes, 9, counter);
        return bytes;
    }

    public long getTime() {
        return (long) timestamp * 1000L;
    }

    public short getPid() {
        return pid;
    }

    public int getCounter() {
        return counter;
    }

    public int getMachineId() {
        return machineId;
    }

    private static final char[] HEX_DIGITS = "0123456789abcdef".toCharArray();

    /** the 24 lower case hex digits of the twelve bytes; the InMemoryDriver compares ids by this text for every document of a scan, so it is built without intermediate Strings */
    public String toString() {
        byte[] b = getBytes();
        char[] text = new char[24];

        for (int i = 0; i < 12; i++) {
            text[2 * i] = HEX_DIGITS[(b[i] >>> 4) & 0x0f];
            text[2 * i + 1] = HEX_DIGITS[b[i] & 0x0f];
        }

        return new String(text);
    }

    @Override
    public int compareTo(MorphiumId o) {
        if (o == null) {
            return -1;
        }
        return toString().compareTo(o.toString());
    }
}
