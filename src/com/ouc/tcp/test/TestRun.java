package com.ouc.tcp.test;

import com.ouc.tcp.app.SystemStart;

import java.io.*;

public class TestRun {
    public static void main(String[] args) throws InterruptedException, IOException {
        // 使用当前目录下的Log.txt文件
        File logFile = new File("Log.txt");

        // 如果文件存在，先删除
        if (logFile.exists()) {
            logFile.delete();
        }

        // 创建新文件
        logFile.createNewFile();
        FileOutputStream fileOutputStream = new FileOutputStream(logFile);

        // 创建只输出到文件的PrintStream
        PrintStream filePrintStream = new PrintStream(fileOutputStream);

        // 创建过滤输出流，过滤掉TCP_Receiver和TCP_Sender的详细日志
        PrintStream filteredPrintStream = new FilteredPrintStream(filePrintStream);

        // 保存原始的System.out
        PrintStream originalOut = System.out;

        // 重定向System.out到过滤输出流
        System.setOut(filteredPrintStream);

        // 清空接收数据文件
        File recvDataFile = new File("recvData.txt");
        if (recvDataFile.exists()) {
            recvDataFile.delete();
        }

        // 输出测试开始信息
        System.out.println("=====================================");
        System.out.println("TCP 协议测试开始");
        System.out.println("输出文件: " + logFile.getAbsolutePath());
        System.out.println("接收数据文件: " + recvDataFile.getAbsolutePath());
        System.out.println("=====================================");

        try {
            // 运行TCP协议测试
            SystemStart.main(null);

            // 等待一段时间确保所有日志写入
            Thread.sleep(1000);

        } catch (Exception e) {
            System.out.println("程序执行异常: " + e.getMessage());
            e.printStackTrace();
        } finally {
            // 延迟关闭输出流
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                // 忽略
            }

            filePrintStream.flush();
            filePrintStream.close();
            fileOutputStream.close();

            // 恢复原始的System.out
            System.setOut(originalOut);
            originalOut.println("=====================================");
            originalOut.println("TCP 协议测试结束");
            originalOut.println("=====================================");
        }
    }

    /**
     * 过滤输出流类，过滤掉TCP_Receiver和TCP_Sender的详细日志
     */
    static class FilteredPrintStream extends PrintStream {
        public FilteredPrintStream(PrintStream out) {
            super(out);
        }

        @Override
        public void println(String x) {
            if (shouldFilter(x)) {
                return; // 过滤掉不需要的日志
            }
            super.println(x);
        }

        @Override
        public void print(String s) {
            if (shouldFilter(s)) {
                return; // 过滤掉不需要的日志
            }
            super.print(s);
        }

        private boolean shouldFilter(String message) {
            if (message == null) return false;

            // 过滤掉包含以下字符串的日志
            return message.contains("** TCP_Receiver") ||
                    message.contains("** TCP_Sender") ||
                    message.contains("Receive packet from:") ||
                    message.contains("Packet data:") ||
                    message.contains("PACKET_TYPE:");
        }
    }
}