MiddlewareChain 调用

```mermaid
flowchart TD
    A["reasoningStream()"] --> B

    subgraph S1["① 准备阶段"]
        B["定义 modelCallCore<br/>真正调用大模型的逻辑"]
        B --> C["MiddlewareChain.build()<br/>组装中间件调用链"]
        C --> D["new ModelCallInput()<br/>封装 messages、tools、options、model"]
    end

    D --> E

    subgraph S2["② 模型调用阶段"]
        E[".apply(input)"]
        E --> F["中间件前置处理"]
        F --> G["modelCallCore<br/>调用大模型"]
        G --> H["中间件后置处理"]
    end

    H --> I["Flux&lt;AgentEvent&gt;<br/>处理后的事件流"]

    subgraph S3["③ 结果处理阶段"]
        I --> J[".doOnNext(event)<br/>每收到一个事件"]
        J --> K{"是文本增量事件？"}
        K -->|是| L["transformedText.append()<br/>拼接文本"]
        K -->|否| M["其他事件直接透传"]
        L --> N["向下游传递事件"]
        M --> N
    end

    I -.->|流正常结束或报错| O[".doOnTerminate()"]
    O --> P["满足回写条件时<br/>context.replaceAccumulatedText()<br/>更新上下文"]
    style G fill: #ffedd5, stroke: #ea580c, stroke-width: 2px, color: #9a3412
    style P fill: #dcfce7, stroke: #16a34a, stroke-width: 2px, color: #166534
    style C fill: #dbeafe, stroke: #2563eb, color: #1e40af
    style E fill: #dbeafe, stroke: #2563eb, color: #1e40af
```

源码

```
return MiddlewareChain
        .build(...)          // ① 组装中间件链
        .apply(...)          // ② 构建模型调用事件流
        .doOnNext(...)       // ③ 收集经过中间件处理的文本
        .doOnTerminate(...); // ④ 结束时回写上下文
```

多个中间件的执行

```mermaid
sequenceDiagram
    participant R as ReActAgent
    participant A as 中间件A<br/>日志
    participant B as 中间件B<br/>脱敏
    participant C as modelCallCore
    participant L as 大模型
    Note over R, L: 请求进入，逐层向内
    R ->> A: apply(input)
    A ->> A: 记录请求日志
    A ->> B: next.apply(input)
    B ->> B: 检查请求内容
    B ->> C: next.apply(input)
    C ->> C: hostBoundary()
    C ->> L: modelCallStream()
    Note over R, L: 事件返回，逐层向外

    loop 流式返回每个事件
        L -->> C: 原始事件
        C ->> C: context 累积原始文本
        C -->> B: 原始事件
        B ->> B: 敏感信息脱敏
        B -->> A: 处理后的事件
        A ->> A: 记录响应日志
        A -->> R: 处理后的事件
        R ->> R: doOnNext() 拼接文本
    end

    Note over R, L: 事件流结束
    R ->> R: doOnTerminate() 回写 context
```
