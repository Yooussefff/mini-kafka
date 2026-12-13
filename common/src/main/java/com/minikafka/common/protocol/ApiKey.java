package com.minikafka.common.protocol;

public enum ApiKey {
    PRODUCE((short) 0),
    FETCH((short) 1),
    LIST_OFFSETS((short) 2),
    METADATA((short) 3),
    CREATE_TOPIC((short) 19);

    private final short code;

    ApiKey(short code) {
        this.code = code;
    }

    public short getCode() {
        return code;
    }

    public static ApiKey fromCode(short code) {
       for (ApiKey apiKey : ApiKey.values()) {
           if (apiKey.code == code) {
               return apiKey;
           }
       }
        throw new IllegalArgumentException("Unknown api key: " + code);
    }
}
