package yp.example;

import java.util.Random;

public class Background {
    public static String Kafka_Bootstrap_Server = "192.168.1.210";
    public static int Kafka_Bootstrap_Port = 9094;
    public static String Schema_Server = "192.168.1.210";
    public static int Schema_Port = 8081;
    public static String Topic = "example-topic-name";
    public static String Get_Kafka_Bootstrap_Server_ConnStr() { return Background.Kafka_Bootstrap_Server + ":" + Background.Kafka_Bootstrap_Port; }
    public static String Get_Schema_ConnStr() { return "http://" + Background.Schema_Server + ":" + Background.Schema_Port; }

    public static String Get_Message_Block(String className) {
        var str = className + ":                                                ";
        str = str.substring(0, 23);
        return str;
    }
    private static final String ALPHANUMERIC = "ABCDEFGHIJKLMNOPQRSTUVWXYZ" + 
                                               "0123456789" + 
                                               "abcdefghijklmnopqrstuvxyz";

    public static String Get_RandomString(int length) {
        var random = new Random();
        var sb = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            int index = random.nextInt(ALPHANUMERIC.length());
            sb.append(ALPHANUMERIC.charAt(index));
        }
        return sb.toString();
    }
    public static int Get_RandomNumber() { return new Random().nextInt(1000); }
}