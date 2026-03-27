package edu.northeastern;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

public class VideoEventDeserializer implements DeserializationSchema<VideoEvent> {

    private transient ObjectMapper mapper;

    @Override
    public void open(InitializationContext context) {
        // Called once when Flink task starts
        // ObjectMapper is not serializable, so we initialize it here
        mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    }

    @Override
    public VideoEvent deserialize(byte[] message) {
        try {
            return mapper.readValue(message, VideoEvent.class);
        } catch (Exception e) {
            // Return null to skip malformed messages
            // Flink will filter nulls out automatically via isEndOfStream
            return null;
        }
    }

    @Override
    public boolean isEndOfStream(VideoEvent event) {
        // This is an unbounded stream — never ends
        return false;
    }

    @Override
    public TypeInformation<VideoEvent> getProducedType() {
        return TypeInformation.of(VideoEvent.class);
    }
}