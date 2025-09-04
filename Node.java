
import java.io.*;                    // นำเข้า I/O stream (อ่าน/เขียนข้อมูลผ่านสตรีม)
import java.net.*;                   // นำเข้าคลาสเครือข่าย (Socket, ServerSocket, MulticastSocket, InetAddress ฯลฯ)
import java.time.Instant;            // ใช้แสดงเวลาปัจจุบัน (timestamp) ใน log
import java.util.*;                  // นำเข้าโครงสร้างข้อมูลทั่วไป (List, Map, Set, Collections, TreeMap/TreeSet)
import java.util.concurrent.*;       // นำเข้าเครื่องมือ concurrent (ConcurrentHashMap, Executors, ScheduledExecutorService, TimeUnit)

public class Node {                  // คลาสหลักของโปรแกรม (ต้องอยู่ในไฟล์ชื่อ Node.java)

    private static final String HOST = "127.0.0.1"; // ที่อยู่ปลายทางสำหรับ TCP (จำลองในเครื่องเดียว ใช้ loopback)
    private static final int TCP_BASE = 5000;       // เบสพอร์ต TCP; พอร์ตจริงของแต่ละ PID = 5000 + PID
    private static final String MCAST_GRP = "239.255.0.1"; // กลุ่ม IP สำหรับ UDP Multicast (ประกาศ HELLO/LEADER)
    private static final int MCAST_PORT = 9999;     // พอร์ตของ UDP Multicast
    // ค่าจังหวะเวลา (มิลลิวินาที): ส่งฮาร์ตบีต/เฮลโล่/ลีดเดอร์, time-out, และช่วงพิมพ์ผล
    private static final long HEARTBEAT_INTERVAL_MS = 1000, // ส่ง HB ทุก 1 วินาที
            HELLO_INTERVAL_MS = 2000, // ส่ง HELLO ทุก 2 วินาที
            LEADER_INTERVAL_MS = 1000, // ถ้าเป็นบอสส่ง LEADER ทุก 1 วินาที
            FAIL_TIMEOUT_MS = 8000, // ถ้าไม่เห็นเกิน 8 วินาที ถือว่า “ตาย”
            PRINT_INTERVAL_MS = 2000;  // พิมพ์สถานะทุก 2 วินาที

    private final int PID, TCP_PORT;                       // PID ของโหนดนี้ และพอร์ต TCP ของโหนดนี้ (5000+PID)
    private final Map<Integer, Long> lastSeen =  new ConcurrentHashMap<>(); // แผนที่บันทึกเวลาที่ “เห็น” โหนดแต่ละตัวล่าสุด (thread-safe)
    private volatile Integer leaderAnnounced = null;        // PID ของบอสที่เพิ่งประกาศล่าสุด (จาก multicast)
    private volatile long leaderLastSeen = 0L;              // เวลา (ms) ที่ได้ยินประกาศบอสล่าสุด
    private final ScheduledExecutorService sch = Executors.newScheduledThreadPool(6); // scheduler สำหรับตั้งงานซ้ำ ๆ
    private MulticastSocket mRx, mTx;                       // mRx = socket รับ multicast, mTx = socket ส่ง multicast
    private NetworkInterface nif;                           // network interface ที่ใช้ join multicast (เช่น en0)

    public Node(int pid) {                                  // คอนสตรัคเตอร์: รับ PID ของโหนดนี้
        PID = pid;                                          // เก็บค่า PID
        TCP_PORT = TCP_BASE + pid;                          // คำนวณพอร์ต TCP จากเบส + PID
        lastSeen.put(PID, System.currentTimeMillis());      // บันทึกว่า “เห็นตัวเอง” ตอนนี้ (กันหลุดจาก alive)
    }

    public void start(String iface) throws Exception {                              // เมธอดเริ่มระบบของโหนด (รับชื่อ iface ได้ เช่น en0)
        nif = (iface != null && !iface.isEmpty()) // ถ้ามีชื่อ iface ส่งมา ให้ใช้ชื่อนั้น
                ? NetworkInterface.getByName(iface) // ดึง interface ตามชื่อ (เช่น en0)
                : NetworkInterface.getByInetAddress(InetAddress.getLocalHost());     // ไม่งั้นเดาจาก local host
        if (nif == null) {                                                           // ถ้ายังหาไม่ได้จริง ๆ
            nif = NetworkInterface.getNetworkInterfaces().nextElement();             // ใช้อินเทอร์เฟซตัวแรกที่หาได้
        }
        mRx = new MulticastSocket(MCAST_MPORT());                                    // เปิด socket รับ multicast ที่พอร์ต 9999
        mRx.joinGroup(new InetSocketAddress(InetAddress.getByName(MCAST_GRP), // เข้ากลุ่ม multicast 239.255.0.1:9999
                MCAST_PORT), nif);
        mRx.setSoTimeout(800);                                                       // ตั้ง timeout ขณะ receive (กันบล็อกค้าง)
        mTx = new MulticastSocket();                                                 // เปิด socket สำหรับส่ง multicast
        mTx.setTimeToLive(1);                                                        // TTL=1 ส่งภายในเครือข่ายใกล้ ๆ
        mTx.setNetworkInterface(nif);                                                // ผูกการส่งกับ interface เดียวกัน
        startTcpListener();                                                          // เปิด TCP server ฟัง heartbeat จากเพื่อน

        sch.scheduleAtFixedRate(this::sendHeartbeats, 300, // ตั้งงานส่ง HB ทุก HEARTBEAT_INTERVAL_MS
                HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS);      // เริ่มหลัง 300 ms
        sch.scheduleAtFixedRate(this::sendHelloMulticast, 500, // ตั้งงานส่ง HELLO ทุก HELLO_INTERVAL_MS
                HELLO_INTERVAL_MS, TimeUnit.MILLISECONDS);          // เริ่มหลัง 500 ms
        sch.scheduleAtFixedRate(this::sendLeaderBeacon, 700, // ตั้งงานส่ง LEADER (ถ้าเราเป็นบอส) ทุก LEADER_INTERVAL_MS
                LEADER_INTERVAL_MS, TimeUnit.MILLISECONDS);         // เริ่มหลัง 700 ms
        sch.scheduleAtFixedRate(() -> lastSeen.put(PID, System.currentTimeMillis()), // ตอกย้ำว่า “เราเองยังอยู่” ทุก 1 วิ
                0, 1000, TimeUnit.MILLISECONDS);
        sch.scheduleAtFixedRate(this::computeAndPrint, 1200, // คำนวณ/พิมพ์สถานะทุก PRINT_INTERVAL_MS
                PRINT_INTERVAL_MS, TimeUnit.MILLISECONDS);          // เริ่มหลัง 1.2 วิ
        sch.execute(this::multicastReadLoop);                                        // รันลูปรับ multicast (HELLO/LEADER)
    }

    private static int MCAST_MPORT() {        // เมธอดเล็ก ๆ เผื่อห่อ logic เรื่องพอร์ต multicast
        return MCAST_PORT;                    // คืนค่าพอร์ต multicast (9999)
    }

    private void startTcpListener() throws IOException {     // เปิด TCP server ฟัง heartbeat
        ServerSocket server = new ServerSocket(TCP_PORT);    // bind ที่พอร์ตของโหนดนี้ (5000+PID)
        sch.execute(() -> {                                  // สร้างเธรดทำงานต่อเนื่องผ่าน scheduler
            while (true) {                                   // ลูปไม่รู้จบ
                try (Socket c = server.accept()) {           // รอรับการเชื่อมต่อจากเพื่อน (บล็อกจนมีคนต่อ)
                    BufferedReader br = new BufferedReader( // สร้างตัวอ่านสตริงจาก input stream
                            new InputStreamReader(c.getInputStream()));
                    String line = br.readLine();             // อ่าน 1 บรรทัด
                    if (line != null && line.startsWith("HB ")) {     // ถ้ารูปแบบขึ้นต้นด้วย "HB "
                        int other = Integer.parseInt(line.split("\\s+")[1]); // แยกเอาเลข PID เพื่อน
                        lastSeen.put(other, System.currentTimeMillis());     // บันทึกว่าเพื่อนคนนี้ “เพิ่งส่ง HB มา”
                    }
                } catch (IOException ignored) {              // ถ้ามี IO error (เช่น ต่อไม่ติด) ก็ข้าม
                }
            }
        });
    }

    private void sendHeartbeats() {                                  // ส่งฮาร์ตบีตให้เพื่อนที่ “น่าจะยังอยู่”
        long now = System.currentTimeMillis();                       // เวลาปัจจุบัน
        for (int p : new ArrayList<>(lastSeen.keySet())) {           // วนสำเนา keySet (กัน concurrent modification)
            if (p == PID) {                                          // ข้ามตัวเอง
                continue;
            }
            Long t = lastSeen.get(p);                                // เวลาเห็นเพื่อน p ล่าสุด
            if (t == null || now - t > FAIL_TIMEOUT_MS) {            // ถ้าไม่เคยเห็นหรือหายเกิน timeout
                continue;                                            // ไม่ส่ง (ถือว่าน่าจะไม่อยู่)
            }
            try (Socket s = new Socket()) {                          // สร้าง socket TCP ชั่วคราว
                s.connect(new InetSocketAddress(HOST, TCP_BASE + p), // ต่อไปยัง HOST:(5000+p)
                        500);                                       // ให้เวลา connect 500 ms
                PrintWriter pw = new PrintWriter(s.getOutputStream(), true); // ตัวเขียนสตริงแบบ auto-flush
                pw.println("HB " + PID);                             // ส่งข้อความ HB <PIDเรา>
            } catch (IOException ignored) {                          // ต่อไม่ติด/ส่งไม่ได้ ก็ข้าม
            }
        }
    }

    private void multicastReadLoop() {                // ลูปรับข้อความจาก multicast group ตลอดเวลา
        byte[] buf = new byte[1024];                  // บัฟเฟอร์รับข้อมูล
        DatagramPacket pkt = new DatagramPacket(buf, buf.length); // แพ็กเก็ตไว้รับ
        while (true) {                                 // ลูปไม่รู้จบ
            try {
                mRx.receive(pkt);                      // รอรับแพ็กเก็ต (อาจ timeout ตามที่ตั้ง)
                String msg = new String(pkt.getData(), // แปลงไบต์เป็นสตริง
                        0, pkt.getLength()).trim();
                handleMulticast(msg);                  // ส่งต่อให้ handler ตีความ
            } catch (SocketTimeoutException ste) {     // หมดเวลารอรับ → เฉย ๆ แล้ววนรอใหม่
            } catch (IOException ioe) {                // ถ้า socket พัง/ปิด → หลุดลูป
                break;
            }
        }
    }

    private void handleMulticast(String msg) {        // ตีความข้อความ multicast ที่ได้รับ
        String[] parts = msg.split("\\s+");           // แยกเป็นคำ ๆ ตามช่องว่าง
        if (parts.length == 0) {                      // ถ้าไม่มีคำเลย
            return;                                   // จบการทำงาน
        }
        long now = System.currentTimeMillis();        // เวลา ณ ปัจจุบัน
        try {
            if ("HELLO".equals(parts[0]) && parts.length >= 3) { // ข้อความ HELLO <pid> <port>
                int other = Integer.parseInt(parts[1]);          // แปลง pid ของอีกฝั่ง
                lastSeen.put(other, now);                        // บันทึกว่า “เห็นโหนดนี้แล้วตอนนี้”
            } else if ("LEADER".equals(parts[0]) && parts.length >= 2) { // ข้อความ LEADER <pid>
                int lid = Integer.parseInt(parts[1]);            // แปลง pid ของบอสที่ประกาศ
                leaderAnnounced = lid;                           // จำว่าใครบอส
                leaderLastSeen = now;                            // และจำเวลาได้ยินล่าสุด
            }
        } catch (Exception ignored) {                            // ถ้า parse พลาดก็ข้าม
        }
    }

    private void sendHelloMulticast() {                  // ส่ง HELLO multicast บอกว่ามีเราอยู่
        sendMulticast("HELLO " + PID + " " + TCP_PORT); // รูปแบบ: HELLO <pid> <port>
    }

    private void sendLeaderBeacon() {                    // ถ้าเราเป็นบอสตามกติกา ให้ส่ง LEADER ย้ำ ๆ
        int leader = computeLeaderFromAlive();           // คำนวณบอสตามกติกา (PID สูงสุดที่ยัง alive)
        if (leader == PID) {                             // ถ้าเราเป็นคนนั้น
            sendMulticast("LEADER " + PID);              // ส่ง LEADER <pidเรา>
        }
    }

    private void sendMulticast(String text) {            // ส่งข้อความ text ไปยัง multicast group
        try {
            byte[] data = text.getBytes();               // แปลงสตริงเป็นไบต์
            DatagramPacket p = new DatagramPacket( // สร้างแพ็กเก็ตปลายทางกลุ่ม 239.255.0.1:9999
                    data, data.length, InetAddress.getByName(MCAST_GRP), MCAST_PORT);
            mTx.send(p);                                 // ส่งออกไป
        } catch (IOException ignored) {                  // ส่งไม่ได้ก็ข้าม
        }
    }

    private void computeAndPrint() {                           // คำนวณสถานะ และพิมพ์โชว์
        long now = System.currentTimeMillis();                 // เวลาปัจจุบัน
        List<Integer> alive = new ArrayList<>();               // รายชื่อโหนดที่ยัง alive
        for (Map.Entry<Integer, Long> e : lastSeen.entrySet()) { // วนทุกโหนดที่เราเคยเห็น
            if (now - e.getValue() <= FAIL_TIMEOUT_MS) {       // ถ้าเพิ่งเห็นภายในช่วง timeout
                alive.add(e.getKey());                         // ถือว่ายังอยู่
            }
        }
        if (!alive.contains(PID)) {                            // กันเหตุพลาด ไม่ให้ตัวเองหลุด
            alive.add(PID);
        }
        int leaderByRule = alive.isEmpty() // บอสตามกติกา (สูงสุดใน alive; ถ้าว่างให้เป็นเรา)
                ? PID
                : Collections.max(alive);
        Integer boss = (leaderAnnounced != null // ถ้ามีประกาศ LEADER ที่ “ยังสด”
                && (now - leaderLastSeen) <= FAIL_TIMEOUT_MS)
                        ? leaderAnnounced // ใช้ค่าที่ประกาศ เพื่อให้ทุกเครื่องตรงกัน
                        : leaderByRule;                        // ไม่งั้นใช้กติกา
        Map<Integer, String> seenMap = new TreeMap<>();        // ตารางโชว์ “เห็นล่าสุดกี่ ms” (เรียงตาม PID)
        for (int p : new TreeSet<>(lastSeen.keySet())) {       // วนเรียง PID
            long t = lastSeen.getOrDefault(p, 0L);             // เวลาเห็นล่าสุดของ PID p (0L ถ้าไม่เคย)
            seenMap.put(p, t == 0 ? "never" : (now - t) + "ms");// แปลงเป็นข้อความอ่านง่าย
        }
        System.out.println("PID " + PID // พิมพ์สรุปสถานะ 1 บรรทัด
                + " | Boss=" + boss
                + " | Alive=" + new TreeSet<>(alive)
                + " | Seen=" + seenMap
                + " | time=" + Instant.now());
    }

    private int computeLeaderFromAlive() {                     // หาค่า “บอสตามกติกา” อย่างรวดเร็ว
        long now = System.currentTimeMillis();                 // เวลาปัจจุบัน
        int max = PID;                                         // อย่างน้อยตัวเราก็อยู่
        for (Map.Entry<Integer, Long> e : lastSeen.entrySet()) { // วนทุกโหนดใน lastSeen
            int p = e.getKey();                                // PID ของโหนดนั้น
            long t = e.getValue();                             // เวลาเห็นล่าสุด
            if (now - t <= FAIL_TIMEOUT_MS) {                  // ถ้ายังสด
                max = Math.max(max, p);                        // เก็บค่า PID สูงสุดที่ยังอยู่
            }
        }
        return max;                                            // คืนค่า PID สูงสุดที่ยังอยู่
    }

    public static void main(String[] args) throws Exception {  // จุดเริ่มโปรแกรม
        if (args.length < 1) {                                 // ต้องมีอย่างน้อย 1 อาร์กิวเมนต์ (PID)
            System.out.println("Usage: java Node <PID> [iface]"); // รูปแบบการใช้งาน
            return;                                            // จบโปรแกรมถ้าไม่ใส่ PID
        }
        int pid = Integer.parseInt(args[0]);                   // แปลงอาร์กิวเมนต์ตัวแรกเป็น PID
        String iface = (args.length >= 2) ? args[1] : null;    // ชื่อ interface (ถ้ามี) เช่น en0 (บน macOS)
        System.setProperty("java.net.preferIPv4Stack", "true");// บังคับให้ Java ใช้ IPv4 (ช่วย multicast บางเครื่อง)
        Node n = new Node(pid);                                // สร้างโหนดใหม่ตาม PID
        n.start(iface);                                        // สตาร์ทระบบ (join multicast, ตั้งงาน, ฟัง TCP)
        Thread.currentThread().join();                         // กันไม่ให้เมนเธรดจบ (โปรแกรมรันต่อไป)
    }
}
