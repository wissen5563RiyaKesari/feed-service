package io.projectsentinel.support;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public final class Images {
    private static final Properties PROPERTIES = load();
    private Images() {}

    private static Properties load() {
        Properties properties = new Properties();
        try (InputStream input = Images.class.getResourceAsStream("/sentinel-images.properties")) {
            if (input == null) throw new IllegalStateException("sentinel-images.properties is missing");
            properties.load(input);
            return properties;
        } catch (IOException e) {
            throw new IllegalStateException("Cannot load sentinel-images.properties", e);
        }
    }

    public static String kafka() { return PROPERTIES.getProperty("kafka.image"); }
    public static String oracle() { return PROPERTIES.getProperty("oracle.tc.image"); }
    public static String postgres() { return PROPERTIES.getProperty("postgres.image"); }
    public static String mailpit() { return PROPERTIES.getProperty("mailpit.image"); }
}
