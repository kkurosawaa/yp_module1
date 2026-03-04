package yp.example;

import java.util.TimerTask;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.internals.ConsumerUtils;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.StringDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializerConfig;
import yp.example.Model.JsonMessage;

import java.util.Arrays;
import java.util.Properties;
import java.time.Duration;
import java.util.ArrayList;

public class BatchMessageConsumer extends TimerTask {
    private KafkaConsumer<String, JsonMessage> consumer;
    public BatchMessageConsumer() {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Background.Get_Kafka_Bootstrap_Server_ConnStr());     //  Адрес сервера
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "e-group-eeee-1");    //  Группа
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");   //  Автокомит
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "0");  //  Время на автокомит
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); //  Начинать с раннего
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "1600");         //  Минимум байт в ответ
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "300000");   //  Время ожидания данных
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());    // Десериализатор ключа
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaJsonSchemaDeserializer.class.getName()); //  Десериализатор значения
        props.put(KafkaJsonSchemaSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, Background.Get_Schema_ConnStr()); //  Адрес схемы
        this.consumer = new KafkaConsumer<String, JsonMessage>(props);

        this.consumer.subscribe(Arrays.asList(Background.Topic)); //
        System.out.println(Background.Get_Message_Block(BatchMessageConsumer.class.getSimpleName()) + "task created");
    }
    @Override public boolean cancel() {
        this.consumer.unsubscribe();
        this.consumer.close();
        return super.cancel();
    }
    @Override public void run() {
        try
        {
            ConsumerRecords<String, JsonMessage> records = this.consumer.poll(Duration.ofMillis(100));
            if(records.count() == 0) {}
            else if(records.count() < 10) {
                System.out.println(Background.Get_Message_Block(BatchMessageConsumer.class.getSimpleName()) + "messages less than 10, count:" + records.count());
            } else {
                var mapper = new ObjectMapper();
                var ids = new ArrayList<String>();
                records.forEach((record -> {
                    var jsonMessage = mapper.convertValue(record.value(), JsonMessage.class);
                    ids.add(jsonMessage.Id.toString()); 
                }));
                this.consumer.commitSync();
                var str = Background.Get_Message_Block(BatchMessageConsumer.class.getSimpleName())
                        + "get and commit " + records.count() + " messages" + " "
                        + "(" + String.join(", ", ids) + ")";
                System.out.println(str);
            } 
        } catch(Exception e) {
            System.out.println(Background.Get_Message_Block(BatchMessageConsumer.class.getSimpleName()) + e.getMessage());
        }
    }
}