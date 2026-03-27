package edu.northeastern;

import com.fasterxml.jackson.annotation.JsonFormat;
import java.time.Instant;
import java.util.UUID;

public class VideoEvent {

    public enum ContentType {
        SHORT_VIDEO, LIVE_STREAM, STORY
    }

    private String videoId;
    private ContentType contentType;
    private long durationMs;
    private String userId;

    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant uploadedAt;

    // Default constructor for Jackson deserialization
    public VideoEvent() {}

    // Factory method — use this to create events
    public static VideoEvent create(ContentType contentType, long durationMs) {
        VideoEvent e = new VideoEvent();
        e.videoId     = UUID.randomUUID().toString();
        e.contentType = contentType;
        e.durationMs  = durationMs;
        e.userId      = "user-" + (int)(Math.random() * 10_000);
        e.uploadedAt  = Instant.now();
        return e;
    }

    // Getters
    public String      getVideoId()     { return videoId; }
    public ContentType getContentType() { return contentType; }
    public long        getDurationMs()  { return durationMs; }
    public String      getUserId()      { return userId; }
    public Instant     getUploadedAt()  { return uploadedAt; }

    // Setters — required by Flink POJO serializer
    public void setVideoId(String videoId)          { this.videoId = videoId; }
    public void setContentType(ContentType t)        { this.contentType = t; }
    public void setDurationMs(long durationMs)       { this.durationMs = durationMs; }
    public void setUserId(String userId)             { this.userId = userId; }
    public void setUploadedAt(Instant uploadedAt)    { this.uploadedAt = uploadedAt; }

    @Override
    public String toString() {
        return String.format("[%s] videoId=%s userId=%s duration=%dms",
                contentType, videoId, userId, durationMs);
    }
}