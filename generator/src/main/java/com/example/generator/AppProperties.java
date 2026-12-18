package com.example.generator;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Загрузчик конфигурации из classpath-файла application.properties.
 * Приоритет: переменная окружения — свойство из файла. Дефолтов в коде нет:
 * отсутствующее значение — ошибка конфигурации, приложение не стартует.
 */
public final class AppProperties {

    private final Properties props = new Properties();

    private AppProperties() {
        try (InputStream in = AppProperties.class.getResourceAsStream("/application.properties")) {
            if (in != null) {
                props.load(in);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Не удалось прочитать application.properties", e);
        }
    }

    /** Загружает свойства из classpath. */
    public static AppProperties load() {
        return new AppProperties();
    }

    /**
     * Строковое значение.
     *
     * @param key    ключ в application.properties
     * @param envKey имя переменной окружения с приоритетом (null — без env)
     * @return значение из env или properties
     * @throws IllegalStateException если значения нет ни в env, ни в properties
     */
    public String getString(String key, String envKey) {
        String env = envValue(envKey);
        if (env != null) return env;
        String v = props.getProperty(key);
        if (v == null || v.isBlank()) {
            throw new IllegalStateException(
                    "Отсутствует конфигурация: ключ '" + key + "' не задан в application.properties"
                            + (envKey != null ? " и в переменной окружения " + envKey : ""));
        }
        return v;
    }

    /** Целочисленное значение. */
    public int getInt(String key, String envKey) {
        return Integer.parseInt(getString(key, envKey).trim());
    }

    /** Длинное целое значение. */
    public long getLong(String key, String envKey) {
        return Long.parseLong(getString(key, envKey).trim());
    }

    /** Дробное значение. */
    public double getDouble(String key, String envKey) {
        return Double.parseDouble(getString(key, envKey).trim());
    }

    /** Булево значение (Boolean.parseBoolean: всё кроме true — false). */
    public boolean getBoolean(String key, String envKey) {
        return Boolean.parseBoolean(getString(key, envKey).trim());
    }

    /** Читает переменную окружения; null — не установлена или пустая. */
    private static String envValue(String envKey) {
        if (envKey == null) return null;
        String env = System.getenv(envKey);
        return (env != null && !env.isBlank()) ? env : null;
    }
}
