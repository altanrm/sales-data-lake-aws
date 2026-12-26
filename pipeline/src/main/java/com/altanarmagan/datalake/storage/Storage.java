package com.altanarmagan.datalake.storage;

import java.util.List;

/** Where files are read from and written to. The pipeline works the same way on S3 and on a local folder. */
public interface Storage {

    byte[] readBytes(String key);

    void writeBytes(String key, byte[] data, String contentType);

    default void writeBytes(String key, byte[] data) {
        writeBytes(key, data, "application/octet-stream");
    }

    boolean exists(String key);

    /** Deleting a key that does not exist is not an error. */
    void delete(String key);

    /** Keys that start with the prefix, sorted. */
    List<String> listKeys(String prefix);
}
