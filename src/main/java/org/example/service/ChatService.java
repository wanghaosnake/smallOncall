package org.example.service;

import com.alibaba.cloud.ai.dashscope.api.DashScopeApi;
import com.alibaba.cloud.ai.dashscope.chat.DashScopeChatModel;
import com.alibaba.cloud.ai.dashscope.chat.DashScopeChatOptions;
import com.alibaba.cloud.ai.graph.agent.ReactAgent;
import com.alibaba.cloud.ai.graph.exception.GraphRunnerException;
import org.example.agent.tool.DateTimeTools;
import org.example.agent.tool.InternalDocsTools;
import org.example.agent.tool.QueryLogsTools;
import org.example.agent.tool.QueryMetricsTools;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.tool.ToolCallback;
import org.springframework.ai.tool.ToolCallbackProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

/**
 * 聊天服务
 * 封装 ReactAgent 对话的公共逻辑，包括模型创建、系统提示词构建、Agent 配置等
 */
@Service
public class ChatService {

    private static final Logger logger = LoggerFactory.getLogger(ChatService.class);

    @Autowired
    private InternalDocsTools internalDocsTools;

    @Autowired
    private DateTimeTools dateTimeTools;

    @Autowired
    private QueryMetricsTools queryMetricsTools;

    @Autowired(required = false)  // Mock 模式下才注册，所以设置为 optional,真实环境通过mcp配置注入
    private QueryLogsTools queryLogsTools;

    @Autowired
    private ToolCallbackProvider tools;

    @Value("${spring.ai.dashscope.api-key}")
    private String dashScopeApiKey;

    /**
     * 创建 DashScope API 实例
     */
    public DashScopeApi createDashScopeApi() {
        return DashScopeApi.builder()
                .apiKey(dashScopeApiKey)
                .build();
    }

    /**
     * 创建 ChatModel
     * @param temperature 控制随机性 (0.0-1.0)
     * @param maxToken 最大输出长度
     * @param topP 核采样参数
     */
    /**
     * 创建 DashScope 聊天模型
     * 
     * 说明：DashScopeChatModel 是 Spring AI 对阿里云通义千问（DashScope）大模型服务的具体实现类。
     * 虽然它本质上是一个“聊天模型”（Chat Model），但由于底层对接的是阿里云 DashScope API，
     * 因此类名中包含了 "DashScope" 前缀，以区分其他厂商（如 OpenAI、Azure 等）的实现。
     *
     * @param dashScopeApi DashScope API 实例，包含认证密钥等信息
     * @param temperature 控制随机性 (0.0-1.0)，值越高输出越随机
     * @param maxToken 最大输出长度
     * @param topP 核采样参数，控制生成文本的多样性
     * @return 配置好的 DashScopeChatModel 实例
     */
    public DashScopeChatModel createChatModel(DashScopeApi dashScopeApi, double temperature, int maxToken, double topP) {
        return DashScopeChatModel.builder()
                .dashScopeApi(dashScopeApi)
                .defaultOptions(DashScopeChatOptions.builder()
                        .withModel(DashScopeChatModel.DEFAULT_MODEL_NAME)
                        .withTemperature(temperature)
                        .withMaxToken(maxToken)
                        .withTopP(topP)
                        .build())
                .build();
    }

    /**
     * 创建标准对话 ChatModel（默认参数）
     */
    /**
     * 创建标准对话 ChatModel（默认参数）
     * @param dashScopeApi DashScope API 实例
     * @return 配置了默认参数的 DashScopeChatModel
     * 
     * 默认参数说明：
     * - temperature: 0.7 (控制随机性，平衡创造性与稳定性)
     * - maxToken: 2000 (最大输出长度)
     * - topP: 0.9 (核采样参数，控制生成文本的多样性)
     */
    public DashScopeChatModel createStandardChatModel(DashScopeApi dashScopeApi) {
        return createChatModel(dashScopeApi, 0.7, 2000, 0.9);
    }


    /**
     * 构建系统提示词（包含历史消息）
     * @param history 历史消息列表
     * @return 完整的系统提示词
     * 
     * 示例输出（当 history 为空时）：
     * "你是一个专业的智能助手，可以获取当前时间、查询天气信息、搜索内部文档知识库，以及查询 Prometheus 告警信息。\n" +
     * "当用户询问时间相关问题时，使用 getCurrentDateTime 工具。\n" +
     * "当用户需要查询公司内部文档、流程、最佳实践或技术指南时，使用 queryInternalDocs 工具。\n" +
     * "当用户需要查询 Prometheus 告警、监控指标或系统告警状态时，使用 queryPrometheusAlerts 工具。\n" +
     * "当用户需要查询腾讯云日志时，请调用腾讯云mcp服务查询,默认查询地域ap-guangzhou,查询时间范围为近一个月。\n\n" +
     * "请基于以上对话历史，回答用户的新问题。"
     * 
     * 示例输出（当 history 包含数据时）：
     * "你是一个专业的智能助手...（前略）...近一个月。\n\n" +
     * "--- 对话历史 ---\n" +
     * "用户: 今天天气怎么样？\n" +
     * "助手: 我无法直接查询实时天气，但我可以帮您查询内部文档或监控信息。\n" +
     * "--- 对话历史结束 ---\n\n" +
     * "请基于以上对话历史，回答用户的新问题。"
     */
    public String buildSystemPrompt(List<Map<String, String>> history) {
        StringBuilder systemPromptBuilder = new StringBuilder();
        
        // 基础系统提示
        systemPromptBuilder.append("你是一个专业的智能助手，可以获取当前时间、查询天气信息、搜索内部文档知识库，以及查询 Prometheus 告警信息。\n");
        systemPromptBuilder.append("当用户询问时间相关问题时，使用 getCurrentDateTime 工具。\n");
        systemPromptBuilder.append("当用户需要查询公司内部文档、流程、最佳实践或技术指南时，使用 queryInternalDocs 工具。\n");
        systemPromptBuilder.append("当用户需要查询 Prometheus 告警、监控指标或系统告警状态时，使用 queryPrometheusAlerts 工具。\n");
        systemPromptBuilder.append("当用户需要查询腾讯云日志时，请调用腾讯云mcp服务查询,默认查询地域ap-guangzhou,查询时间范围为近一个月。\n\n");
        
        // 添加历史消息
        if (!history.isEmpty()) {
            systemPromptBuilder.append("--- 对话历史 ---\n");
            for (Map<String, String> msg : history) {
                String role = msg.get("role");
                String content = msg.get("content");
                if ("user".equals(role)) {
                    systemPromptBuilder.append("用户: ").append(content).append("\n");
                } else if ("assistant".equals(role)) {
                    systemPromptBuilder.append("助手: ").append(content).append("\n");
                }
            }
            systemPromptBuilder.append("--- 对话历史结束 ---\n\n");
        }
        
        systemPromptBuilder.append("请基于以上对话历史，回答用户的新问题。");
        
        return systemPromptBuilder.toString();
    }

    /**
     * 动态构建方法工具数组
     * 根据 cls.mock-enabled 决定是否包含 QueryLogsTools
     */
    /**
     * 动态构建方法工具数组
     * 
     * 模式说明：
     * 1. Mock 模式 (queryLogsTools != null):
     *    - 场景：本地开发或测试环境，未连接真实的 MCP (Model Context Protocol) 服务器。
     *    - 实现：通过 Spring 依赖注入本地的 QueryLogsTools Bean（通常是一个模拟实现或直连客户端）。
     *    - 行为：将 queryLogsTools 加入 methodTools，Agent 直接调用该 Java 对象的方法进行日志查询。
     * 
     * 2. 真实模式 (queryLogsTools == null):
     *    - 场景：生产环境或集成测试环境，连接了真实的 MCP 服务器。
     *    - 实现：MCP 服务器作为外部服务提供日志查询能力。通过 ToolCallbackProvider (tools) 自动发现并注册 MCP 暴露的工具。
     *    - 行为：不包含本地的 queryLogsTools。Agent 使用由 MCP 提供的远程工具进行日志查询。
     * 
     * 为什么使用的 Tools 和 Mock 模式不一样？
     * - 核心区别在于“日志查询”能力的来源不同。
     * - Mock 模式下，日志查询是“本地方法调用” (Local Method Tool)，因此需要显式添加到 buildMethodToolsArray。
     * - 真实模式下，日志查询是“远程 MCP 工具” (Remote MCP Tool)，它通过 getToolCallbacks() 动态加载，不需要也不应该出现在本地方法工具数组中，以避免冲突或重复定义。
     * - 其他工具 (dateTimeTools, internalDocsTools, queryMetricsTools) 在这两种模式下均由本地 Java 方法提供，因此保持不变。
     */
    public Object[] buildMethodToolsArray() {
        if (queryLogsTools != null) {
            // Mock 模式：包含本地实现的 QueryLogsTools
            return new Object[]{dateTimeTools, internalDocsTools, queryMetricsTools, queryLogsTools};
        } else {
            // 真实模式：不包含本地 QueryLogsTools，日志查询功能由 MCP 服务通过 ToolCallbackProvider 提供
            return new Object[]{dateTimeTools, internalDocsTools, queryMetricsTools};
        }
    }

    /**
     * 真实模式下才会使用 MCP 提供的工具回调列表，因此在真实环境中，日志查询工具由 MCP 提供，不需要本地实现
     * 获取工具回调列表，mcp服务提供的工具
     */
    public ToolCallback[] getToolCallbacks() {
        return tools.getToolCallbacks();
    }

    /**
     * 记录可用工具列表：mcp服务提供的工具
     */
    public void logAvailableTools() {
        ToolCallback[] toolCallbacks = tools.getToolCallbacks();
        logger.info("可用工具列表:");
        for (ToolCallback toolCallback : toolCallbacks) {
            logger.info(">>> {}", toolCallback.getToolDefinition().name());
        }
    }

    /**
     * 创建 ReactAgent
     * @param chatModel 聊天模型
     * @param systemPrompt 系统提示词
     * @return 配置好的 ReactAgent
     */
    /**
     * 创建 ReactAgent
     * @param chatModel 聊天模型，用于处理自然语言理解和生成
     * @param systemPrompt 系统提示词，定义 Agent 的行为准则、可用工具说明及对话历史上下文
     * @return 配置好的 ReactAgent 实例
     */
    public ReactAgent createReactAgent(DashScopeChatModel chatModel, String systemPrompt) {
        return ReactAgent.builder()
                .name("intelligent_assistant") // Agent 的名称标识
                .model(chatModel) // 设置底层使用的聊天模型
                .systemPrompt(systemPrompt) // 设置系统提示词，包含角色设定和上下文信息
                .methodTools(buildMethodToolsArray()) // 设置本地 Java 方法作为工具供 Agent 调用
                .tools(getToolCallbacks()) // 设置通过 MCP 或其他来源注入的工具回调
                .build(); // 构建并返回 ReactAgent 实例
    }

    /**
     * 执行 ReactAgent 对话（非流式）
     * @param agent ReactAgent 实例
     * @param question 用户问题
     * @return AI 回复
     */
    public String executeChat(ReactAgent agent, String question) throws GraphRunnerException {
        logger.info("执行 ReactAgent.call() - 自动处理工具调用");
        var response = agent.call(question);
        String answer = response.getText();
        logger.info("ReactAgent 对话完成，答案长度: {}", answer.length());
        return answer;
    }
}
