package com.ecommerce.functions;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.ecommerce.models.UserBehavior;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

/**
 * UserBehavior 反序列化器
 */
public class UserBehaviorDeserializer implements DeserializationSchema<UserBehavior> {
    private static final DateTimeFormatter formatter = DateTimeFormatter.ISO_DATE_TIME;

    @Override
    public UserBehavior deserialize(byte[] message) throws IOException {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonObject obj = JsonParser.parseString(json).getAsJsonObject();
            
            String timestampStr = getFirstNonNull(obj, "timestamp", "eventTime", "event_time");
            String userId = getFirstNonNull(obj, "userId", "user_id");
            String sessionId = getFirstNonNull(obj, "sessionId", "session_id");
            String action = getFirstNonNull(obj, "action");

            if (timestampStr == null || userId == null || action == null) {
                return null;
            }

            UserBehavior behavior = new UserBehavior();
            try {
                behavior.setTimestamp(LocalDateTime.parse(timestampStr, formatter));
            } catch (DateTimeParseException ex) {
                return null;
            }

            behavior.setUserId(userId);
            behavior.setSessionId(sessionId);
            behavior.setAction(action);
            behavior.setProductId(getFirstNonNull(obj, "productId", "product_id"));
            behavior.setProductCategory(getFirstNonNull(obj, "productCategory", "product_category"));
            behavior.setPrice(getAsDoubleOrZero(obj, "price", "amount"));
            behavior.setIpAddress(getFirstNonNull(obj, "ipAddress", "ip_address"));
            behavior.setDeviceType(getFirstNonNull(obj, "deviceType", "device_type"));
            behavior.setProvince(getFirstNonNull(obj, "province"));
            behavior.setCity(getFirstNonNull(obj, "city"));

            return behavior;
        } catch (Exception e) {
            throw new IOException("Failed to deserialize UserBehavior", e);
        }
    }

    private static String getFirstNonNull(JsonObject obj, String... keys) {
        for (String key : keys) {
            if (obj.has(key) && !obj.get(key).isJsonNull()) {
                return obj.get(key).getAsString();
            }
        }
        return null;
    }

    private static double getAsDoubleOrZero(JsonObject obj, String... keys) {
        for (String key : keys) {
            if (obj.has(key) && !obj.get(key).isJsonNull()) {
                try {
                    return obj.get(key).getAsDouble();
                } catch (NumberFormatException ignored) {
                    // 尝试下一个 key
                }
            }
        }
        return 0.0d;
    }

    @Override
    public boolean isEndOfStream(UserBehavior nextElement) {
        return false;
    }

    @Override
    public TypeInformation<UserBehavior> getProducedType() {
        return TypeInformation.of(UserBehavior.class);
    }
}

