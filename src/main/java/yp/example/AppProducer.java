package yp.example;

import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Properties;
import java.util.TimerTask;
import java.util.UUID;

import yp.example.Model.JsonMessage;

public class AppProducer extends TimerTask {
    private Producer<String, JsonMessage> producer;
    private int id = 1;
    public AppProducer() {
        var props = new Properties();
        
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Background.Get_Kafka_Bootstrap_Server_ConnStr());    //  Адрес сервера
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());     //  Сериализация ключа
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaJsonSchemaSerializer.class.getName()); //  Сериализация значения
    //    props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "120000");
    //    props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "60000");
    //    props.put(ProducerConfig.LINGER_MS_CONFIG, "10");
    //   props.put(ProducerConfig.LINGER_MS_CONFIG, "1");   

        props.put(ProducerConfig.ACKS_CONFIG, "1");     //  Согласно задания "Как минимум один"
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "60000" );  //  Время на доставку
        props.put(ProducerConfig.RETRIES_CONFIG, "5");  //  Пытаться 5 раз
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, "500");   //  Задержка между попутками отправить
        props.put(KafkaJsonSchemaSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, Background.Get_Schema_ConnStr());      //  Адрес схемы
        props.put(KafkaJsonSchemaSerializerConfig.AUTO_REGISTER_SCHEMAS, "true");    //  Автоматичеая регистрация схемы
        this.producer = new KafkaProducer<String, JsonMessage>(props);  

        System.out.println(Background.Get_Message_Block(AppProducer.class.getSimpleName()) + "task created");
    }
    @Override public boolean cancel() {
        this.producer.close();
        return super.cancel();
    }

    @Override public void run() {
        var jsonMessage = new JsonMessage();
        jsonMessage.Id = this.id++;
        jsonMessage.Name = Background.Get_RandomString(20);
        var record = new ProducerRecord<String, JsonMessage>(Background.Topic, UUID.randomUUID().toString(), jsonMessage);
        try {
            this.producer.send(record);
        //    this.producer.flush();
            System.out.println(Background.Get_Message_Block(AppProducer.class.getSimpleName()) + "Sent message ( Id = " + jsonMessage.Id + ")");
        } catch(Exception ex) {
            System.out.println(Background.Get_Message_Block(AppProducer.class.getSimpleName()) + "Filed to send message send. " + ex.getMessage());
        }
    }
}