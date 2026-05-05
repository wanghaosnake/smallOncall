package org.example.dto;

import lombok.Getter;
import lombok.Setter;

/**
 * 文档分片
 */
@Setter
@Getter
public class DocumentChunk {

    // Getters and Setters
    /**
     * 分片内容
     */
    private String content;

    /**
     * 分片在原文档中的起始字符位置（从0开始）
     *
     * <p>表示分片内容的第一个字符在原文档中的索引位置。
     * 例如：原文档 "Hello World"，如果分片内容为 "World"，则 startIndex = 6</p>
     */
    private int startIndex;

    /**
     * 分片在原文档中的结束字符位置（从0开始）
     *
     * <p>表示分片内容的最后一个字符在原文档中的索引位置。
     * 例如：原文档 "Hello World"，如果分片内容为 "World"，则 endIndex = 10</p>
     */
    private int endIndex;

    /**
     * 分片序号（从0开始）
     *
     * <p>表示该分片在文档所有分片中的顺序编号。
     * 例如：一个文档被分成3个分片，则它们的 chunkIndex 分别为 0、1、2</p>
     */
    private int chunkIndex;

    /**
     * 分片标题或上下文信息
     *
     * <p>通常提取自Markdown文档的标题（如 # 标题），用于提供分片的上下文信息，
     * 帮助大模型更好地理解分片内容的含义。</p>
     */
    private String title;

    public DocumentChunk() {
    }

    public DocumentChunk(String content, int startIndex, int endIndex, int chunkIndex) {
        this.content = content;
        this.startIndex = startIndex;
        this.endIndex = endIndex;
        this.chunkIndex = chunkIndex;
    }

    @Override
    public String toString() {
        return "DocumentChunk{" +
                "chunkIndex=" + chunkIndex +
                ", title='" + title + '\'' +
                ", contentLength=" + (content != null ? content.length() : 0) +
                ", startIndex=" + startIndex +
                ", endIndex=" + endIndex +
                '}';
    }
}
