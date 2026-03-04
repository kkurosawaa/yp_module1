package yp.example;

import java.util.TimerTask;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializerConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

import yp.example.Model.JsonMessage;

public class SingleMessageConsumer extends TimerTask {
    private KafkaConsumer<String, JsonMessage> consumer;
    public SingleMessageConsumer() {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Background.Get_Kafka_Bootstrap_Server_ConnStr());    //  Адрес сервера
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "e-group-eeee-0");    //  Группа
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");    //  Автокомит
    //    props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); //  Начинать с раннего
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "10");         //  Минимум байт в ответ
    //    props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "1000");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());    // Десериализация ключа
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaJsonSchemaDeserializer.class.getName()); // Десериализация значения
        props.put(KafkaJsonSchemaSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, Background.Get_Schema_ConnStr());     // Адрес схемы
        this.consumer = new KafkaConsumer<String, JsonMessage>(props);

        this.consumer.subscribe(Arrays.asList(Background.Topic));

         System.out.println(Background.Get_Message_Block(SingleMessageConsumer.class.getSimpleName()) + "task created");
    }
     @Override public boolean cancel() {
        this.consumer.unsubscribe();
        this.consumer.close();
        return super.cancel();
    }
    @Override public void run() {
        try
        {
            ConsumerRecords<String, JsonMessage> records = this.consumer.poll(Duration.ofMillis(10));
            var mapper = new ObjectMapper();
            records.forEach((record -> {
                var jsonMessage = mapper.convertValue(record.value(), JsonMessage.class);
                var str = Background.Get_Message_Block(SingleMessageConsumer.class.getSimpleName())
                    //      + "offset = " + record.offset()
                    //      + ", key = " + record.key()
                          + "Get message (" + "offset: " + record.offset() + "Id = " + jsonMessage.Id + ", Name = " + jsonMessage.Name  + ")";
                System.out.println(str);    
            }));
        } catch(Exception e) {
            System.out.println(Background.Get_Message_Block(SingleMessageConsumer.class.getSimpleName()) + e.getMessage());
        }
    }
}