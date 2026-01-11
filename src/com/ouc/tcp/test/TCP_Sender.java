package com.ouc.tcp.test;

import com.ouc.tcp.client.TCP_Sender_ADT;
import com.ouc.tcp.message.*;

import java.net.InetAddress;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class TCP_Sender extends TCP_Sender_ADT {

    private TCP_PACKET tcpPack;
    private volatile int flag = 1;

    // 发送窗口参数
    private int base = 0;  // 窗口左值
    private int nextIndex = 0;  // 下一个包的存放位置

    // Reno拥塞控制参数
    private int cwnd = 1;  // 初始拥塞窗口大小 = 1
    private int ssthresh = 16;  // 慢开始门限，初始值为16
    private int congestionAvoidanceCount = 0;  // 记录进入拥塞避免状态时收到的ACK数

    // 窗口与计时器
    private Map<Integer, TCP_PACKET> packets = new ConcurrentHashMap<>();  // 存储发方窗口的包
    private Timer timer;  // 唯一的重传计时器（对应窗口最左边的包）

    // 重复ACK检测（用于快重传）
    private int lastACKSequence = -1;  // 上一次收到的ACK的包的seq
    private int lastACKSequenceCount = 0;  // 收到重复ACK的次数

    // Reno标志
    private int RENO_FLAG = 1;

    // 调试信息
    private int[] cwndChangeList = new int[1000];
    private int cwndChangeListIndex = 0;
    private int[] ssthreshChangeList = new int[1000];
    private int ssthreshChangeListIndex = 0;
    private int[] ackChangeList = new int[1000];
    private int ackChangeListIndex = 0;

    public TCP_Sender() {
        super();
        super.initTCP_Sender(this);
        System.out.println("=== TCP Reno Sender Initialized ===");
        System.out.println("Initial cwnd=" + cwnd + ", ssthresh=" + ssthresh);
    }

    @Override
    public void rdt_send(int dataIndex, int[] appData) {
        // 生成TCP数据报（设置序号和数据字段/校验和）
        tcpH.setTh_seq(dataIndex * appData.length + 1); // 包序号设置为字节流号
        tcpS.setData(appData);
        tcpPack = new TCP_PACKET(tcpH, tcpS, destinAddr);

        // 更新带有checksum的TCP报文头
        tcpH.setTh_sum(CheckSum.computeChkSum(tcpPack));
        tcpPack.setTcpH(tcpH);

        // 判断发送窗口是否已满
        if (isFull()) {
            System.out.println("\nSliding Window is full (cwnd=" + cwnd + ")");
            flag = 0;
        }

        // 等待ACK报文
        while (flag == 0) {
            // 等待窗口有空闲
        }

        // 计算当前包的简化序号
        int currentSequence = (tcpPack.getTcpH().getTh_seq() - 1) / 100;

        // 将包放入发送窗口（使用深克隆）
        try {
            TCP_PACKET clonedPacket = cloneTCPPacket(tcpPack);
            putPacket(clonedPacket);
        } catch (Exception e) {
            e.printStackTrace();
            // 如果克隆失败，使用原包
            putPacket(tcpPack);
        }

        // 记录变化（第一个包）
        if (currentSequence == 0) {
            appendChange(currentSequence);
        }

        // 发送TCP数据报
        udt_send(tcpPack);
    }

    @Override
    public void udt_send(TCP_PACKET stcpPack) {
        tcpH.setTh_eflag((byte)7);
        System.out.println("Sending packet seq=" + ((stcpPack.getTcpH().getTh_seq() - 1) / 100) +
                " (cwnd=" + cwnd + ", ssthresh=" + ssthresh + ")");
        client.send(stcpPack);
    }

    @Override
    public void waitACK() {
        // 空实现
    }

    @Override
    public void recv(TCP_PACKET recvPack) {
        if (CheckSum.computeChkSum(recvPack) == recvPack.getTcpH().getTh_sum()) {
            int ackNum = recvPack.getTcpH().getTh_ack();
            int currentSequence = (ackNum - 1) / 100;

            System.out.println("Receive ACK Number: " + currentSequence + " (ackNum=" + ackNum + ")");

            // 处理ACK
            receiveACK(currentSequence);

            if (!isFull()) {
                this.flag = 1;
            }
        } else {
            System.out.println("ACK checksum error!");
        }
    }

    /*====== 深克隆TCP_PACKET方法 ======*/
    private TCP_PACKET cloneTCPPacket(TCP_PACKET original) {
        try {
            // 克隆TCP_HEADER
            TCP_HEADER originalHeader = original.getTcpH();
            TCP_HEADER clonedHeader = new TCP_HEADER();
            clonedHeader.setTh_seq(originalHeader.getTh_seq());
            clonedHeader.setTh_ack(originalHeader.getTh_ack());
            clonedHeader.setTh_sum(originalHeader.getTh_sum());
            clonedHeader.setTh_eflag(originalHeader.getTh_eflag());

            // 克隆TCP_SEGMENT
            TCP_SEGMENT originalSegment = original.getTcpS();
            TCP_SEGMENT clonedSegment = new TCP_SEGMENT();
            int[] originalData = originalSegment.getData();
            int[] clonedData = new int[originalData.length];
            System.arraycopy(originalData, 0, clonedData, 0, originalData.length);
            clonedSegment.setData(clonedData);

            // 获取目标地址
            InetAddress destAddr = original.getSourceAddr();

            // 创建新的TCP_PACKET
            TCP_PACKET clonedPacket = new TCP_PACKET(clonedHeader, clonedSegment, destAddr);

            return clonedPacket;
        } catch (Exception e) {
            throw new RuntimeException("Failed to clone TCP_PACKET", e);
        }
    }

    /*====== 发送窗口和拥塞控制方法 ======*/

    // 判断窗口是否已满
    private boolean isFull() {
        return cwnd <= packets.size();
    }

    // 向窗口中加入包
    private void putPacket(TCP_PACKET packet) {
        int currentSequence = (packet.getTcpH().getTh_seq() - 1) / 100;

        // 计时器逻辑：如果窗口是空的，说明这是当前窗口的第一个包，启动计时器
        if (packets.isEmpty()) {
            timer = new Timer();
            // 1秒后超时，执行RetransmitTask
            timer.schedule(new RetransmitTask(), 1000, 1000);
        }

        packets.put(currentSequence, packet);

        // 如果是最后一个分组，则输出记录数组
        if (currentSequence == 999) {
            System.out.println("***** Change List Show *****");
            System.out.println("cwnd changes: " + Arrays.toString(Arrays.copyOf(cwndChangeList, cwndChangeListIndex)));
            System.out.println("ssthresh changes: " + Arrays.toString(Arrays.copyOf(ssthreshChangeList, ssthreshChangeListIndex)));
            System.out.println("ack changes: " + Arrays.toString(Arrays.copyOf(ackChangeList, ackChangeListIndex)));
            System.out.println("***** Show End *****");
        }
    }

    // 在cwnd、ssthresh和ack变化列表中加入新值
    private void appendChange(int currentSequence) {
        cwndChangeList[cwndChangeListIndex++] = cwnd;
        ssthreshChangeList[ssthreshChangeListIndex++] = ssthresh;
        ackChangeList[ackChangeListIndex++] = currentSequence;
    }

    // 接收到ACK
    private void receiveACK(int currentSequence) {
        // 计算这个ACK到底确认了几个包（累计确认数量）
        int ackedCount = 0;
        if (lastACKSequence != -1) {
            ackedCount = currentSequence - lastACKSequence;
        } else {
            // 第一次收到ACK，确认了从0到currentSequence的所有包
            ackedCount = currentSequence + 1;
        }

        System.out.println("本次ACK确认了 " + ackedCount + " 个数据包");

        // 收到重复ACK（快重传/快恢复）
        if (currentSequence == lastACKSequence) {
            lastACKSequenceCount++;

            if (lastACKSequenceCount == 4) {  // 三个重复ACK，执行快重传
                if (packets.containsKey(currentSequence + 1)) {
                    // 快重传
                    System.out.println("***** Fast Retransmit for seq=" + (currentSequence + 1) + " *****");
                    TCP_PACKET packet = packets.get(currentSequence + 1);

                    // 重新计算校验和并发送
                    short checksum = CheckSum.computeChkSum(packet);
                    packet.getTcpH().setTh_sum(checksum);

                    client.send(packet);

                    // 重置计时器
                    if (timer != null) {
                        timer.cancel();
                    }
                    timer = new Timer();
                    timer.schedule(new RetransmitTask(), 1000, 1000);
                }

                // 快恢复
                if (RENO_FLAG == 1) {
                    /*TCP Reno版本*/
                    System.out.println("***** Fast Recovery (Reno) *****");
                    // 乘法减小：门限ssthresh降为当前窗口的一半
                    if (cwnd / 2 < 2) {
                        System.out.println("ssthresh: " + ssthresh + " ---> 2");
                        ssthresh = 2;  // ssthresh不得小于2
                    } else {
                        System.out.println("ssthresh: " + ssthresh + " ---> " + cwnd / 2);
                        ssthresh = cwnd / 2;
                    }
                    // Reno将窗口cwnd设置为新的ssthresh（即减半），而不是置1
                    System.out.println("cwnd: " + cwnd + " ---> " + ssthresh);
                    cwnd = ssthresh;
                    congestionAvoidanceCount = 0;
                } else {
                    /*TCP Tahoe版本*/
                    System.out.println("***** Fast Recovery (Tahoe) *****");
                    if (cwnd / 2 < 2) {
                        System.out.println("ssthresh: " + ssthresh + " ---> 2");
                        ssthresh = 2;
                    } else {
                        System.out.println("ssthresh: " + ssthresh + " ---> " + cwnd / 2);
                        ssthresh = cwnd / 2;
                    }
                    System.out.println("cwnd: " + cwnd + " ---> 1");
                    cwnd = 1;
                    congestionAvoidanceCount = 0;
                }
                appendChange(currentSequence);
            }
        } else { // 收到新的ACK（不是重复的）
            // 取消计时器
            if (timer != null) {
                timer.cancel();
            }

            // 收到新的ACK，滑动窗口：清除缓冲区里已经被确认的包
            for (int i = lastACKSequence + 1; i <= currentSequence; i++) {
                packets.remove(i);
            }

            // 更新ACK记录
            int oldLastACKSequence = lastACKSequence;
            lastACKSequence = currentSequence;
            lastACKSequenceCount = 1;

            // 如果窗口中仍有分组，则重开计时器
            if (!packets.isEmpty()) {
                timer = new Timer();
                timer.schedule(new RetransmitTask(), 1000, 1000);
            }

            // 拥塞窗口调整
            if (cwnd < ssthresh) {
                // 慢启动修复版
                System.out.println("***** Slow Start *****");
                int oldCwnd = cwnd;
                // 既然接收方帮我合并了ACK，那我就把合并的数量加回来
                cwnd += ackedCount;
                System.out.println("cwnd: " + oldCwnd + " ---> " + cwnd);
                appendChange(currentSequence);
            } else {
                // 拥塞避免修复版
                System.out.println("***** Congestion Avoidance *****");
                // 累计确认的包数
                congestionAvoidanceCount += ackedCount;
                System.out.println("累计确认计数: " + congestionAvoidanceCount + "/" + cwnd);

                // 每确认cwnd个数据包，cwnd增加1
                while (congestionAvoidanceCount >= cwnd) {
                    congestionAvoidanceCount -= cwnd;
                    int oldCwnd = cwnd;
                    cwnd++;
                    System.out.println("cwnd: " + oldCwnd + " ---> " + cwnd);
                    appendChange(currentSequence);
                }
            }
        }
    }

    /*====== 重传任务内部类 ======*/
    class RetransmitTask extends TimerTask {
        @Override
        public void run() {
            // 清空拥塞避免计数器
            congestionAvoidanceCount = 0;

            // 立刻重传分组（窗口左沿）
            if (packets.containsKey(lastACKSequence + 1)) {
                TCP_PACKET packet = packets.get(lastACKSequence + 1);
                System.out.println("***** Timeout Retransmit seq=" + (lastACKSequence + 1) + " *****");

                // 重新计算校验和并发送
                short checksum = CheckSum.computeChkSum(packet);
                packet.getTcpH().setTh_sum(checksum);

                client.send(packet);
            }

            // 超时重传后的窗口调整
            System.out.println("***** Timeout Recovery *****");
            if (cwnd / 2 < 2) {
                System.out.println("ssthresh: " + ssthresh + " ---> 2");
                ssthresh = 2;
            } else {
                System.out.println("ssthresh: " + ssthresh + " ---> " + cwnd / 2);
                ssthresh = cwnd / 2;
            }

            System.out.println("cwnd: " + cwnd + " ---> 1");
            cwnd = 1;

            appendChange(lastACKSequence);
        }
    }
}