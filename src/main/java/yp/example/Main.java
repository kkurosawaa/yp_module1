package yp.example;

import java.util.Timer;

public class Main {
    public static void main(String[] args) {

        // Задание TimerTask для Producer
        var producerDelay  = 0;
        var producerRepeat = 1000;
        var producerTimer = new Timer();
        producerTimer.schedule(new AppProducer(), producerDelay, producerRepeat);

        // Задание TimerTask для cunsumer 1 (SingleMessageConsumer)
        var singleMessageConsumerDelay  = 300;
        var singleMessageConsumerRepeat = 1000;
        var singleMessageConsumerTimer = new Timer();
        singleMessageConsumerTimer.schedule(new SingleMessageConsumer(), singleMessageConsumerDelay, singleMessageConsumerRepeat);

         // Задание TimerTask для cunsumer 2 (BatchMessageConsumer)
        var batchMessageConsumerDelay  = 500;
        var batchMessageConsumerRepeat = 2000;
        var batchMessageConsumerTimer = new Timer();
        batchMessageConsumerTimer.schedule(new BatchMessageConsumer(), batchMessageConsumerDelay, batchMessageConsumerRepeat);

        try {
            while (true) {
                Thread.sleep(1000);
            }
        } catch (InterruptedException e) {
            e.printStackTrace();
        } finally {
            producerTimer.cancel();
            singleMessageConsumerTimer.cancel();
            batchMessageConsumerTimer.cancel();
        }

    }
}