package kafka.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import kafka.metrics.MetricsCollector;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;


public class MetricWebServer {

    private static final int PORT = 9999;

    public static void main(String[] args) throws Exception {
        start(10000);
    }

    public static void start(int brokerId) {
        MetricsCollector.initBrokerId(brokerId);

        // 创建 http server 需要2个入参，第一个是监听的端口，第二个是允许最大的等待队列
        // 当前我们的web场景是提供指标监控能力，大约30秒调用一次，因此这个队列不需要设置太大
        HttpServer server;
        try {
            server = HttpServer.create(new InetSocketAddress(PORT), 5);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        server.createContext("/metrics", new MetricsHandler());
        server.start();
        System.out.printf("metric collect web server started on port %s, broker id %s %n", PORT, brokerId);
    }


    private static class MetricsHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            long begin = System.currentTimeMillis();
            byte[] resp = doCollect(begin);
            //设置响应头
            exchange.getResponseHeaders().add("Content-Type", "text/html; charset=UTF-8");
            //设置响应code和内容长度
            exchange.sendResponseHeaders(200, resp.length);
            //设置响应内容
            exchange.getResponseBody().write(resp);
            //关闭处理器
            exchange.close();

            long totalCost = System.currentTimeMillis() - begin;
            System.out.printf("collect finished, counter %s, size %s byte, total time cost %s ms %n",
                    MetricsCollector.collectCounter(), resp.length, totalCost);
        }

        private byte[] doCollect(long begin) {
            String metricsContent = null;
            try {
                metricsContent = MetricsCollector.collect();
            } catch (Exception e) {
                e.printStackTrace();
            }

            byte[] result;
            if (metricsContent != null && !metricsContent.isEmpty()) {
                result = metricsContent.getBytes(StandardCharsets.UTF_8);
            } else {
                result = new byte[0];
            }

            System.out.printf("pure collect time cost %s ms %n", (System.currentTimeMillis() - begin));
            return result;
        }
    }
}
