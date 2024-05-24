package org.apache.kafka.common;


import java.util.Timer;
import java.util.TimerTask;

public class Common {

    /** 1-PRODUCER    2-CONSUMER */
    public static int MOD_FLAG = 1;

    public static String BOOTSTRAP_CONFIG = "127.0.0.1:9092";

    public static String TOPIC_NAME = "topic2";

    public static String USER_NAME = "";
    public static String PASSWORD = "";

    public static int PER_PULL_MSG_NUM = 2000;

    public static int SINGLE_MSG_SIZE = 568;

    public static int PRODUCE_SEND_MSG_NUM = 100000000;

//    public static void closeLog() {
//        ILoggerFactory factory = LoggerFactory.getILoggerFactory();
//        if(factory instanceof LoggerContext) {
//            LoggerContext ctx = (LoggerContext)factory;
//            ctx.stop();
//        }
//    }


    public static void main(String[] args) throws InterruptedException {
        Timer timer = new Timer();
        timer.scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                try {
                    Thread.sleep(5000);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                System.out.println(123);
            }
        }, 0, 1000);

//        Thread.sleep(999999999);
    }

    public static void sleepSecond(int second) {
        try {
            Thread.sleep(second * 1000L);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
