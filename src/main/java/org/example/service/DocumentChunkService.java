package org.example.service;

import org.example.config.DocumentChunkConfig;
import org.example.dto.DocumentChunk;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 文档分片服务
 * 负责将长文档切分为多个有语义完整性的小片段
 */
@Service
public class DocumentChunkService {

    private static final Logger logger = LoggerFactory.getLogger(DocumentChunkService.class);

    @Autowired
    private DocumentChunkConfig chunkConfig;

    /**
     * 智能分片文档
     * 优先按照标题、段落边界进行分割，保持语义完整性
     * 
     * @param content 文档内容
     * @param filePath 文件路径（用于日志）
     * @return 文档分片列表
     */
    public List<DocumentChunk> chunkDocument(String content, String filePath) {
        List<DocumentChunk> chunks = new ArrayList<>();

        if (content == null || content.trim().isEmpty()) {
            logger.warn("文档内容为空: {}", filePath);
            return chunks;
        }

        // 1. 首先尝试按标题分割（Markdown格式）
        List<Section> sections = splitByHeadings(content);
        
        // 2. 对每个章节进行进一步分片
        //globalChunkIndex代表当前章节的切片开始位置
        int globalChunkIndex = 0;
        for (Section section : sections) {
            List<DocumentChunk> sectionChunks = chunkSection(section, globalChunkIndex);
            chunks.addAll(sectionChunks);
            globalChunkIndex += sectionChunks.size();
        }

        logger.info("文档分片完成: {} -> {} 个分片", filePath, chunks.size());
        return chunks;
    }

    /**
     * 按照 Markdown 标题分割文档
     *
     * <p>该方法会识别文档中的 Markdown 标题（# 到 ######），将文档分割成多个章节（Section）。
     * 每个章节包含标题、内容和在原文档中的起始位置。</p>
     *
     * <p>分割规则：
     * <ul>
     *   <li>使用正则表达式匹配行首的 Markdown 标题格式</li>
     *   <li>两个标题之间的内容属于上一个标题对应的章节</li>
     *   <li>如果文档没有任何标题，则整个文档作为一个章节</li>
     * </ul>
     *
     * @param content 完整的文档内容
     * @return 分割后的章节列表，每个章节包含标题、内容和起始位置
     */
    private List<Section> splitByHeadings(String content) {
        List<Section> sections = new ArrayList<>();
        
        // 匹配 Markdown 标题：# 标题, ## 标题, ### 标题等
        Pattern headingPattern = Pattern.compile("^(#{1,6})\\s+(.+)$", Pattern.MULTILINE);

        /*
        * Matcher matcher = pattern.matcher("# CPU问题");

        * // matcher.find() 查找下一个匹配的子串，找到返回 true
        if (matcher.find()) {
        // 整个匹配的文本
        matcher.group(0);      // 结果: "# CPU问题"

        // 第1个捕获组（# 符号）
        matcher.group(1);      // 结果: "#"

        // 第2个捕获组（标题文字）
        matcher.group(2);      // 结果: "CPU问题"

        // 4. 获取匹配的起始位置
        int start = matcher.start();
        // 结果: 0（从第0个字符开始）

        // 5. 获取匹配的结束位置
        int end = matcher.end();
        // 结果: 10（"# CPU问题"共10个字符，end指向下一个位置）
        }
        */
        Matcher matcher = headingPattern.matcher(content);

        int lastEnd = 0;
        String currentTitle = null;

        // 遍历所有匹配的标题，采用"延迟保存"策略：遇到新标题时才保存上一个章节
        while (matcher.find()) {
            //lastEnd代表上一个标题的开始位置
            //保存上一个章节：从 lastEnd 到当前标题开始位置之间的内容为上一个标题的正文，
            //标题会保存在 content 中，同时也会单独保存在 title 字段中。
            if (lastEnd < matcher.start()) {
                String sectionContent = content.substring(lastEnd, matcher.start()).trim();
                if (!sectionContent.isEmpty()) {
                    // 注意：这里使用的是 currentTitle（上一个标题），而不是刚找到的新标
                    sections.add(new Section(currentTitle, sectionContent, lastEnd));
                }
            }

            // 更新当前标题为新找到的标题文字（第2个捕获组），供下一次循环使用
            currentTitle = matcher.group(2).trim();
            lastEnd = matcher.start();
        }

        // 添加最后一个章节（从最后一个标题到文档末尾的内容）
        if (lastEnd < content.length()) {
            String sectionContent = content.substring(lastEnd).trim();
            if (!sectionContent.isEmpty()) {
                sections.add(new Section(currentTitle, sectionContent, lastEnd));
            }
        }

        // 如果没有找到任何标题，将整个文档作为一个无标题章节
        if (sections.isEmpty()) {
            sections.add(new Section(null, content, 0));
        }

        return sections;
    }

    /**
     * 对单个章节进行分片
     * 
     * <p>主要逻辑说明：
     * 1. 如果章节内容较短，直接作为一个分片返回。
     * 2. 如果章节内容较长，按段落分割后逐个累加到当前分片缓冲区。
     * 3. 当缓冲区内容加上新段落超过最大尺寸时，截断并保存当前分片。
     * 4. 【关键】为了保持上下文连贯性，从已保存的分片末尾提取一部分文本作为“重叠内容”（Overlap）。
     * 5. 这个重叠内容会作为下一个分片的【起始内容】，而不是替换下一段原始数据的开头。
     *    也就是说，下一个分片的内容 = 重叠内容 + 新段落 + ...
     * 6. 关于索引（startIndex）：
     *    - 当前分片的结束位置是 `currentStartIndex + chunkContent.length()`。
     *    - 下一个分片的起始位置需要回退重叠部分的长度，即 `currentStartIndex + chunkContent.length() - overlap.length()`。
     *    - 这样保证了重叠部分在原文档中的物理位置是正确的，不会破坏序号或位置映射。</p>
     */
    private List<DocumentChunk> chunkSection(Section section, int startChunkIndex) {
        List<DocumentChunk> chunks = new ArrayList<>();
        String content = section.content;
        String title = section.title;

        // 如果章节内容小于最大尺寸，直接作为一个分片
        if (content.length() <= chunkConfig.getMaxSize()) {

            // 创建文档分片对象
            // 参数1: content - 分片的文本内容
            // 参数2: section.startIndex - 分片在原文档中的起始字符位置
            // 参数3: section.startIndex + content.length() - 分片在原文档中的结束字符位置
            // 参数4: startChunkIndex - 分片的全局索引序号
            DocumentChunk chunk = new DocumentChunk(
                content, 
                section.startIndex, 
                section.startIndex + content.length(), 
                startChunkIndex
            );
            chunk.setTitle(title);
            chunks.add(chunk);
            return chunks;
        }

        // 章节内容较长，需要进一步分片
        // 优先在段落边界分割
        List<String> paragraphs = splitByParagraphs(content);
        
        StringBuilder currentChunk = new StringBuilder();
        int currentStartIndex = section.startIndex;
        int chunkIndex = startChunkIndex;

        for (String paragraph : paragraphs) {
            // 如果当前分片加上新段落超过最大尺寸
            if (currentChunk.length() > 0 && 
                currentChunk.length() + paragraph.length() > chunkConfig.getMaxSize()) {
                
                // 保存当前分片
                String chunkContent = currentChunk.toString().trim();
                DocumentChunk chunk = new DocumentChunk(
                    chunkContent,
                    currentStartIndex,
                    currentStartIndex + chunkContent.length(),
                    chunkIndex++
                );
                chunk.setTitle(title);
                chunks.add(chunk);

                // 开始新分片，包含重叠部分
                String overlap = getOverlapText(chunkContent);
                currentChunk = new StringBuilder(overlap);
                currentStartIndex = currentStartIndex + chunkContent.length() - overlap.length();
            }

            currentChunk.append(paragraph).append("\n\n");
        }

        // 保存最后一个分片
        if (currentChunk.length() > 0) {
            String chunkContent = currentChunk.toString().trim();
            DocumentChunk chunk = new DocumentChunk(
                chunkContent,
                currentStartIndex,
                currentStartIndex + chunkContent.length(),
                chunkIndex
            );
            chunk.setTitle(title);
            chunks.add(chunk);
        }

        return chunks;
    }


    /**
     * 按段落分割文本
     * 
     * <p>注意：这里使用双换行符 (\n\n+) 而不是单换行符 (\n) 进行分割，原因如下：
     * <ul>
     *   <li><b>语义完整性</b>：在 Markdown 和纯文本中，单换行符通常仅表示行内折行（软换行），
     *       而双换行符才标志着一个逻辑段落的结束（硬换行）。</li>
     *   <li><b>避免过度切片</b>：如果使用单换行符分割，会导致一个完整的句子或段落被拆分成多个碎片，
     *       破坏上下文连贯性，影响后续向量检索的效果。</li>
     *   <li><b>兼容性</b>：正则 \n\n+ 匹配两个或更多连续换行符，能兼容段间存在多个空行的情况。</li>
     * </ul>
     *
     * @param content 待分割的文本内容
     * @return 段落列表
     */
    private List<String> splitByParagraphs(String content) {
        List<String> paragraphs = new ArrayList<>();
        
        // 按双换行符（段落边界）分割，兼容多个连续空行
        String[] parts = content.split("\n\n+");
        for (String part : parts) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                paragraphs.add(trimmed);
            }
        }

        return paragraphs;
    }

    /**
     * 获取重叠文本（Overlap）
     * 
     * <p>主要作用：
     * 从当前分片（Chunk）的末尾提取一部分内容，作为下一个分片的开头。
     * 这样做的目的是保持上下文的连贯性，避免因为硬性切割导致语义中断，
     * 有助于后续向量检索或 LLM 理解时保留更多上下文信息。</p>
     *
     * <p>关于“是否替换下一段内容开头”的回答：
     * 是的。在 {@link #chunkSection} 方法中，当创建新的分片时：
     * 1. `currentChunk` 会被初始化为这个重叠文本（`new StringBuilder(overlap)`）。
     * 2. 随后新的段落会追加到这个 `currentChunk` 后面。
     * 3. 因此，生成的重叠内容确实成为了下一个分片内容的起始部分。</p>
     *
     * @param text 当前分片的完整文本内容
     * @return 用于下一个分片开头的重叠文本片段
     */
    private String getOverlapText(String text) {
        int overlapSize = Math.min(chunkConfig.getOverlap(), text.length());
        if (overlapSize <= 0) {
            return "";
        }

        // 从末尾提取指定长度的重叠内容
        String overlap = text.substring(text.length() - overlapSize);
        
        // 尝试在句子边界截断，以保持语义完整性
        // 查找最后一个中文句号、问号或感叹号的位置
        int lastSentenceEnd = Math.max(
            overlap.lastIndexOf('。'),
            Math.max(overlap.lastIndexOf('？'), overlap.lastIndexOf('！'))
        );
        
        // 如果找到的句子结束符位置超过重叠区域的一半，则认为这是一个有效的句子边界
        // 截取该符号之后的内容作为重叠部分，避免以半个句子开始
        if (lastSentenceEnd > overlapSize / 2) {
            return overlap.substring(lastSentenceEnd + 1).trim();
        }

        // 如果没有找到合适的句子边界，则直接返回截取的重叠文本
        return overlap.trim();
    }

    /**
     * 章节数据类
     */
    private static class Section {
        String title;
        String content;
        int startIndex;

        Section(String title, String content, int startIndex) {
            this.title = title;
            this.content = content;
            this.startIndex = startIndex;
        }
    }
}
