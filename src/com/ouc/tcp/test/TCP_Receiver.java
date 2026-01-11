package com.ouc.tcp.test;

import com.ouc.tcp.client.TCP_Receiver_ADT;
import com.ouc.tcp.message.*;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.net.InetAddress;
import java.util.*;

public class TCP_Receiver extends TCP_Receiver_ADT {

    private TCP_PACKET ackPack;
    private InetAddress senderAddr;
    private int expectedSequence = 0;

    // 接收窗口数据结构
    private LinkedList<TCP_PACKET> packets = new LinkedList<>();  // 存储还没交付的TCP_PACKET
    private Map<Integer, TCP_PACKET> storagePackets = new HashMap<>();  // 缓存失序分组
    private Queue<int[]> dataQueue = new LinkedList<>();

    // 延迟确认计时器
    private Timer ackTimer;

    public TCP_Receiver() {
        super();
        super.initTCP_Receiver(this);
        System.out.println("=== TCP Reno Receiver Initialized (with Delayed ACK) ===");
    }

    @Override
    public void rdt_recv(TCP_PACKET recvPack) {
        // 检查校验和
        if (CheckSum.computeChkSum(recvPack) == recvPack.getTcpH().getTh_sum()) {
            // 保存发送方地址
            this.senderAddr = recvPack.getSourceAddr();

            int currentSequence = (recvPack.getTcpH().getTh_seq() - 1) / 100;

            System.out.println("\n=== RENO RECEIVER ===");
            System.out.println("Received seq=" + currentSequence + ", expected=" + expectedSequence);

            // --- 分支1：收到期望的有序包 ---
            if (expectedSequence == currentSequence) {
                System.out.println("In-order packet received");

                // 1. 存入数据
                dataQueue.add(recvPack.getTcpS().getData());
                expectedSequence += 1;

                // 2. 处理缓存中能接上的包
                while (storagePackets.containsKey(expectedSequence)) {
                    dataQueue.add(storagePackets.get(expectedSequence).getTcpS().getData());
                    storagePackets.remove(expectedSequence);
                    expectedSequence += 1;
                }

                // 3. 交付数据
                if (dataQueue.size() >= 20 || (currentSequence >= 899 && currentSequence <= 999)) {
                    deliver_data();
                }

                // 【核心修改】延迟确认逻辑
                // 如果是正常有序的包，不立即回复，而是启动计时器等待
                if (ackTimer == null) {
                    ackTimer = new Timer();
                    // 500ms后发送确认
                    ackTimer.schedule(new AckTask(), 500);
                }
                // 如果ackTimer已经在跑了，就什么都不做，让它继续跑（累积确认）
            }
            // --- 分支2：收到乱序包（说明中间丢包了） ---
            else if (currentSequence > expectedSequence) {
                System.out.println("Out-of-order packet, caching and sending immediate duplicate ACK");

                // 缓存失序分组
                if (!storagePackets.containsKey(currentSequence)) {
                    storagePackets.put(currentSequence, recvPack);
                }

                // 【核心修改】快重传触发逻辑
                // 遇到乱序包，必须 *立刻* 发送重复ACK，不能延迟！
                System.out.println("Sending immediate duplicate ACK for seq: " + (expectedSequence - 1));
                sendImmediateACK(expectedSequence - 1);
            } else {
                // 重复包
                System.out.println("Duplicate packet received: seq=" + currentSequence);
                // 立即发送ACK
                sendImmediateACK(expectedSequence - 1);
            }
        } else {
            // 校验和错误
            System.out.println("Checksum error! Packet corrupted");
            // 立即发送重复ACK
            sendImmediateACK(expectedSequence - 1);
        }
    }

    // 将包插入到缓存链表的正确位置
    private void putPacket(TCP_PACKET packet) {
        int currentSequence = (packet.getTcpH().getTh_seq() - 1) / 100;

        // 寻找插入位置
        int index = 0;
        while (index < this.packets.size() &&
                currentSequence > (this.packets.get(index).getTcpH().getTh_seq() - 1) / 100) {
            index++;
        }

        // 插入逻辑（包含去重）
        if (index == this.packets.size() ||
                currentSequence != (this.packets.get(index).getTcpH().getTh_seq() - 1) / 100) {
            this.packets.add(index, packet);
        }
    }

    // 滑动窗口：将连续的包移入交付队列
    private void slid() {
        while (!this.packets.isEmpty() &&
                (this.packets.getFirst().getTcpH().getTh_seq() - 1) / 100 == this.expectedSequence) {
            this.dataQueue.add(this.packets.poll().getTcpS().getData());
            this.expectedSequence++;
        }

        if (this.dataQueue.size() >= 20 || this.expectedSequence == 1000) {
            deliver_data();
        }
    }

    // 接收包（滑动窗口版本）
    private int receivePacket(TCP_PACKET packet) {
        int currentSequence = (packet.getTcpH().getTh_seq() - 1) / 100;

        // 判断：这个包是不是需要的？
        if (currentSequence >= this.expectedSequence) {
            // 如果是新包（可能是期望的，也可能是乱序的），需要处理
            putPacket(packet);
        }
        // 如果是旧包（重复的），直接忽略不存

        slid();
        return this.expectedSequence - 1;
    }

    // 立即发送ACK（用于乱序包和校验错误）
    private void sendImmediateACK(int ackSeq) {
        // 取消可能存在的延迟计时器
        if (ackTimer != null) {
            ackTimer.cancel();
            ackTimer = null;
        }

        // 生成ACK报文段
        tcpH.setTh_ack((ackSeq) * 100 + 1);
        ackPack = new TCP_PACKET(tcpH, tcpS, this.senderAddr);
        tcpH.setTh_sum(CheckSum.computeChkSum(ackPack));

        // 发送ACK
        reply(ackPack);

        System.out.println("Immediate ACK sent for seq: " + ackSeq);
    }

    // 发送延迟ACK
    private void sendDelayedACK() {
        // 生成ACK报文段
        int ackSeq = expectedSequence - 1;
        tcpH.setTh_ack((ackSeq) * 100 + 1);
        ackPack = new TCP_PACKET(tcpH, tcpS, this.senderAddr);
        tcpH.setTh_sum(CheckSum.computeChkSum(ackPack));

        // 发送ACK
        reply(ackPack);

        System.out.println("Delayed ACK sent for seq: " + ackSeq);

        // 计时器任务完成，清空计时器引用
        ackTimer = null;
    }

    // 计时器任务类
    class AckTask extends TimerTask {
        @Override
        public void run() {
            System.out.println("Delayed ACK timer expired, sending cumulative ACK for seq: " + (expectedSequence - 1));
            sendDelayedACK();
        }
    }

    @Override
    public void deliver_data() {
        File fw = new File("recvData.txt");
        BufferedWriter writer;

        try {
            writer = new BufferedWriter(new FileWriter(fw, true));

            while (!dataQueue.isEmpty()) {
                int[] data = dataQueue.poll();
                for (int i = 0; i < data.length; i++) {
                    writer.write(data[i] + "\n");
                }
                writer.flush();
            }
            writer.close();

            System.out.println("Data delivered to file, remaining in queue: " + dataQueue.size());
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    @Override
    public void reply(TCP_PACKET replyPack) {
        tcpH.setTh_eflag((byte)7);
        client.send(replyPack);
    }
}