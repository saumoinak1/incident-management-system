# Incident Management System
## Technical Design & Architecture Guide

**Version:** 3.0  
**Status:** Active — Sole Reference Document  
**Classification:** Internal — Engineering  
**Date:** May 2026

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [System Architecture](#2-system-architecture)
3. [LangChain vs LangGraph — Decision Guide](#3-langchain-vs-langgraph--decision-guide)
4. [Abstraction Layer Design](#4-abstraction-layer-design)
5. [Agent Configuration via MD Files](#5-agent-configuration-via-md-files)
6. [Connector Architecture](#6-connector-architecture)
7. [API Specification](#7-api-specification)
8. [Non-Functional Requirements](#8-non-functional-requirements)
9. [End-to-End Workflow](#9-end-to-end-workflow)
10. [Database Design — MongoDB](#10-database-design--mongodb)
11. [Database Design — Weaviate Vector DB](#11-database-design--weaviate-vector-db)
12. [JSON Schema Reference](#12-json-schema-reference)
13. [Embedding Strategy — OCI Gen AI API](#13-embedding-strategy--oci-gen-ai-api)
14. [Knowledge Base Operations](#14-knowledge-base-operations)
15. [Known vs Unknown Issue Routing](#15-known-vs-unknown-issue-routing)
16. [LLM Inference Pipeline](#16-llm-inference-pipeline)
17. [Basic RAI Guardrails](#17-basic-rai-guardrails)
18. [Auto-Healer — MVP1 Scope vs Phase 2](#18-auto-healer--mvp1-scope-vs-phase-2)
19. [Source System Write-Back](#19-source-system-write-back)
20. [Notification System](#20-notification-system)
21. [UI Dashboard and Governance](#21-ui-dashboard-and-governance)
22. [Task Checklist and Delivery Plan](#22-task-checklist-and-delivery-plan)
- [Appendix A — Environment Variables](#appendix-a--environment-variables)
- [Appendix B — Kafka Topic Configuration](#appendix-b--kafka-topic-configuration)
- [Appendix C — Directory Structure](#appendix-c--directory-structure)

---
## 1. Executive Summary

The Incident Management System (IMS) is a cloud-native, AI-augmented platform that ingests operational incidents from any source system, routes them through a Retrieval-Augmented Generation (RAG) pipeline backed by a Weaviate vector store, and produces ranked remediation recommendations for human-approved execution.

**MVP1 is strictly human-in-the-loop.** The only automated action permitted in MVP1 is Kubernetes pod recycle for one specific scenario (service1 calls service2, service2 is down), executed only after engineer approval.

### 1.1 Core Capabilities

| Capability | Description |
|---|---|
| Incident Ingestion | REST API single, bulk (50 records), and combined facade endpoint |
| Source Normalisation | Adapters for ServiceNow, Jira; plug-and-play via ITicketingSystem |
| Raw Storage | MongoDB stores original JSON payload as-is plus IMS metadata |
| Embedding | OCI Gen AI shared API - Cohere Embed v3 (1024-dim, zero hosting cost) |
| Semantic Search | Weaviate hybrid search (vector + BM25) - top-K with similarity score |
| Known Issue Path | KB similarity >= 0.75 - retrieve historical resolution, skip LLM |
| Unknown Issue Path | KB similarity < 0.75 - LangChain RAG + Grok - min 3 recommendations |
| Historical Data Load | Bulk indexing of historical resolved incidents to seed Weaviate KB |
| Dual LLM Inference | Primary + secondary (fallback) Grok endpoints |
| Basic RAI Guardrails | Confidence threshold, minimum recommendations, auto-exec enforcement |
| K8s Auto-Heal (MVP1) | LangGraph agent - pod recycle after human approval (one scenario only) |
| Human-in-the-Loop | Configurable approval gate; manual handling terminal path |
| Source Write-Back | Resolution status pushed back to ServiceNow/Jira on close |
| Dashboard | React governance, approval queue, KB explorer, configuration, analytics |

### 1.2 Technology Stack

| Layer | Technology | Notes |
|---|---|---|
| Language | Python 3.11+ | |
| API Framework | FastAPI | |
| Frontend | React 18 + TypeScript | |
| AI Chains | LangChain | RAG pipeline, prompt templates, output parsers |
| AI Agents | LangGraph | K8s recycler (MVP1); full orchestrator (Phase 2) |
| Embedding | OCI Gen AI - Cohere Embed v3 | Shared API; zero hosting cost |
| LLM | Grok (MVP1) | Abstraction allows swap to OCI Gen AI LLM or Azure OpenAI |
| Message Broker | Apache Kafka | Async inter-service communication |
| Primary Database | MongoDB | Raw incidents, analysis, audit trail, config |
| Vector Database | Weaviate (existing OCI instance) | Knowledge base |
| Hosting | Oracle Cloud Infrastructure (OCI) | |
| Containerisation | Docker / Kubernetes | |

### 1.3 Team and Timeline

| Person | Role | Availability |
|---|---|---|
| Shibashish | Project Executor + Python Dev | 2 hrs/day |
| Vikram | Architect + Python Dev | 2 hrs/day |
| Sai Dhinesh | Python Dev | 6 hrs/day |
| Other Developer | Python Dev | 4 hrs/day |
| Karthik (Infra) | Infra Team | Parallel track |

Sprint 1 starts 22 May 2026. Five sprints. End date 24 July 2026.
Total effort: 467 PH copilot-adjusted (30% productivity gain). Infra: 48 PH parallel.

---
## 2. System Architecture

### 2.1 High-Level Architecture

```
+------------------------------------------------------------------------+
|                        INCIDENT SOURCES                                |
|  ServiceNow | Jira | PagerDuty | Custom Webhook | Manual Push          |
+------------------------------------+-----------------------------------+
                                     | POST /api/v1/incidents/analyze
                                     v
+------------------------------------------------------------------------+
|                INGESTION + SOURCE ADAPTER LAYER                        |
|            ITicketingSystem.normalize() -> NormalizedIncident          |
+------------------------------------+-----------------------------------+
                                     |
                          +----------v----------+
                          |    KAFKA BROKER      |
                          +----------+----------+
         +----------------+----------+-----------+----------------+
         v                           v                            v
+----------------+       +--------------------+       +----------------------+
|  STORAGE SVC   |       |   EMBEDDING SVC    |       |   ROUTING ENGINE     |
|  MongoDB       |       |   OCI Gen AI API   |       |  score >= 0.75       |
|  raw + audit   |       |   Cohere Embed v3  |       |  -> Known Handler    |
+----------------+       |   (1024-dim)       |       |  score < 0.75        |
                         +--------+-----------+       |  -> Unknown Handler  |
                                  |                   +----------+-----------+
                                  v                              |
                         +--------------------+                  |
                         |  VECTOR DB SVC     |<-----------------+
                         |  Weaviate (OCI)    | hybrid search
                         +--------+-----------+
                                  | top-K results + similarity scores
                  +---------------+-------------------+
                  |                                   |
          [Known >= 0.75]                   [Unknown < 0.75]
                  |                                   |
       +----------+----------+           +------------+----------+
       |  KNOWN HANDLER      |           |  UNKNOWN HANDLER      |
       |  (LangChain)        |           |  (LangChain RAG)      |
       |  Retrieve KB result |           |  Context Builder      |
       |  No LLM call        |           |  POST /analyzer/prim  |
       |  Fast + low cost    |           |  Grok LLM -> JSON     |
       +----------+----------+           +------------+----------+
                  +------------------+------------------+
                                     |
                             RAI Guardrails
                     (confidence, min recs, auto_exec=false)
                                     |
                         Recommendations + Confidence Scores
                                     |
                             +-------v--------+
                             |  HUMAN REVIEW  |  <- Dashboard Approval Queue
                             |  (mandatory)   |
                             +---+-------+----+
                         Accept  |       |  Reject
                                 |       |
                         +-------v--+  +-v---------------------+
                         | K8s AGENT|  | MANUAL HANDLING       |
                         | LangGraph|  | terminal, no loop     |
                         +-------+--+  +-----------------------+
                                 |
                         +-------v-----------------+
                         | UPDATE + WRITE-BACK     |
                         | MongoDB status updated  |
                         | Weaviate KB updated     |
                         | Source system synced    |
                         +-------------------------+
```

### 2.2 Historical Data Load Path

```
HISTORICAL INCIDENTS (CSV / ServiceNow export / Jira bulk export)
         |
         v
POST /api/v1/kb/index/bulk          POST /api/v1/kb/index/reindex
         |                                      |
         v                                      v
  Source Adapter                     Fetch all from MongoDB
  normalize() each record            Re-embed with current model
         |                                      |
         +------------------+------------------+
                            v
        OCI Gen AI Embed API (batch 96 per API call, chunked automatically)
                            |
                            v
        Weaviate bulk_import (HNSW indexed, cosine distance)
                            |
                            v
GET /api/v1/kb/index/status -> entry count, failures, coverage report
```

### 2.3 Service-to-Framework Assignment

| Service | Framework | Reason |
|---|---|---|
| Embedding Service | OCI SDK direct call | Stateless API call, no chain needed |
| KB Search | Weaviate Python client | Native client, no chain needed |
| Context Builder | LangChain | Prompt template composition |
| Known Issue Handler | LangChain | Retrieval chain, no LLM call |
| Unknown Issue Handler | LangChain | Full RAG (retriever -> prompt -> LLM -> parser) |
| Response Parser | LangChain | JsonOutputParser |
| RAI Guardrails | Pure Python | Rule-based, no LLM |
| K8s Agent (MVP1) | LangGraph | Stateful: approve -> execute -> verify -> update |
| Full Auto-Healer (Phase 2) | LangGraph | Multi-step, rollback, human interrupt |
| Feedback Loop | LangChain | Simple KB update chain |
| Historical Bulk Loader | Python + OCI SDK | Batch processing, no chain |

---
## 3. LangChain vs LangGraph - Decision Guide

### 3.1 Mental Model

```
LangChain  =  A pipeline.
              Input -> step1 -> step2 -> output.
              Stateless. Completes in one round-trip.
              Think: assembly line.

LangGraph  =  A state machine.
              Nodes + edges + persistent state.
              Can pause, wait for humans, retry, roll back.
              Think: workflow engine with memory.
```

### 3.2 Use LangChain When

Use LangChain for any operation that is a single-pass transformation, stateless between calls, a RAG pipeline, or completes in one round-trip.

| Use Case in IMS | Why LangChain |
|---|---|
| Unknown Issue Handler | retrieve -> prompt -> LLM -> JSON (one pass, stateless) |
| Known Issue Handler | format KB result for display, no state needed |
| Response parser | strip code fences, JSON decode (pure transform) |
| Feedback loop | update KB after resolution (one-shot write) |
| Prompt template management | ChatPromptTemplate (stateless) |

**LangChain code pattern - Unknown Issue RAG chain:**
```python
from langchain.prompts import ChatPromptTemplate
from langchain_core.output_parsers import JsonOutputParser

prompt = ChatPromptTemplate.from_template(INCIDENT_ANALYSIS_PROMPT)
chain  = prompt | grok_llm | JsonOutputParser()

result = chain.invoke({
    "incident_id":    incident.incident_id,
    "title":          incident.title,
    "severity":       incident.severity,
    "description":    incident.description[:400],
    "affected":       ", ".join(incident.affected_services),
    "error_logs":     format_error_logs(incident.logs),
    "citations":      format_citations(kb_results),
    "citation_count": len(kb_results)
})
# result -> { root_cause, suggested_actions, confidence_score, citations_used }
```

### 3.3 Use LangGraph When

Use LangGraph for operations that require persistent state, a human-in-the-loop interrupt, conditional branching on prior step outcomes, retry/rollback, or long-running execution.

| Use Case in IMS | Why LangGraph |
|---|---|
| K8s Pod Recycle Agent (MVP1) | Human approval interrupt; retry health check; persistent audit state |
| Full Auto-Healer (Phase 2) | Multi-action sequencing; rollback on failure; multi-service scope |

**LangGraph code pattern - K8s Recycler state machine:**
```python
from langgraph.graph import StateGraph, END
from langgraph.checkpoint.memory import MemorySaver
from typing import TypedDict, Literal

class AgentState(TypedDict):
    incident_id:     str
    action:          dict
    approval_status: Literal["pending", "approved", "rejected"]
    exec_result:     dict | None
    health_status:   str | None
    retry_count:     int
    terminal:        bool

def request_approval(state: AgentState) -> AgentState:
    """Send notification. Graph pauses here until engineer responds."""
    send_approval_notification(state["incident_id"], state["action"])
    return {**state, "approval_status": "pending"}

def execute_action(state: AgentState) -> AgentState:
    """Call Kubernetes connector to recycle pod."""
    connector = KubernetesConnector.from_agent_config("agents/k8s_recycler.md")
    result    = connector.recycle_pod(
        namespace  = state["action"]["target_namespace"],
        deployment = state["action"]["target_resource"])
    return {**state, "exec_result": result,
            "retry_count": state.get("retry_count", 0) + 1}

def verify_health(state: AgentState) -> AgentState:
    """Health check - pod Running + service responding."""
    connector = KubernetesConnector.from_agent_config("agents/k8s_recycler.md")
    status    = connector.check_health(state["action"]["target_resource"])
    return {**state, "health_status": status}

def update_records(state: AgentState) -> AgentState:
    update_incident_db(state["incident_id"], state["exec_result"])
    update_kb_entry(state["incident_id"], state["exec_result"])
    return {**state, "terminal": True}

def handle_rejection(state: AgentState) -> AgentState:
    mark_manual_handling(state["incident_id"])
    return {**state, "terminal": True}

def escalate_failure(state: AgentState) -> AgentState:
    send_escalation_notification(state["incident_id"], "K8s auto-heal failed after retry")
    return {**state, "terminal": True}

def route_approval(state: AgentState) -> str:
    return "execute_action" if state["approval_status"] == "approved" else "handle_rejection"

def route_health(state: AgentState) -> str:
    if state["health_status"] == "healthy": return "update_records"
    if state.get("retry_count", 0) < 1:    return "execute_action"  # one retry
    return "escalate_failure"

graph = StateGraph(AgentState)
for name, fn in [("request_approval", request_approval),
                 ("execute_action",   execute_action),
                 ("verify_health",    verify_health),
                 ("update_records",   update_records),
                 ("handle_rejection", handle_rejection),
                 ("escalate_failure", escalate_failure)]:
    graph.add_node(name, fn)

graph.set_entry_point("request_approval")
graph.add_conditional_edges("request_approval", route_approval,
    {"execute_action": "execute_action", "handle_rejection": "handle_rejection"})
graph.add_edge("execute_action", "verify_health")
graph.add_conditional_edges("verify_health", route_health,
    {"update_records": "update_records",
     "execute_action": "execute_action",
     "escalate_failure": "escalate_failure"})
graph.add_edge("update_records",   END)
graph.add_edge("handle_rejection", END)
graph.add_edge("escalate_failure", END)

# interrupt_before pauses execution and waits for human approval signal
app = graph.compile(checkpointer=MemorySaver(), interrupt_before=["execute_action"])
```

### 3.4 Decision Flowchart

```
Does the task wait for a human or external event?           YES -> LangGraph
Does the task need retry or rollback based on outcome?      YES -> LangGraph
Does it maintain state across minutes or hours?             YES -> LangGraph
Single-pass RAG pipeline (retrieve -> prompt -> parse)?     YES -> LangChain
One-shot LLM call with structured JSON output?              YES -> LangChain
Can it be a plain Python function with no loops?            YES -> LangChain
Needs a state machine diagram to describe it fully?         YES -> LangGraph
```

---

## 4. Abstraction Layer Design

Every integration point is accessed through a stable interface - never a concrete implementation. To swap any component, change one line in `ProviderRegistry.bootstrap()`. All business logic is unchanged.

### 4.1 Layer Diagram

```
+----------------------------------------------------------+
|                    BUSINESS LOGIC                        |
|  handlers, routing, RAG chain, guardrails, agents        |
+---------------------------+------------------------------+
                            | calls interfaces only
                            v
+----------------------------------------------------------+
|               ABSTRACTION INTERFACES                     |
|  IEmbeddingProvider    IVectorDB    ILLMProvider          |
|  ITicketingSystem      IActionConnector    INotifier     |
+---------------------------+------------------------------+
                            | concrete implementations registered at startup
                            v
+----------------------------------------------------------+
|                   CONNECTOR LAYER                        |
|  OCIGenAIEmbedding     WeaviateVectorDB                  |
|  GrokLLM               ServiceNowAdapter  JiraAdapter    |
|  KubernetesConnector   SlackNotifier  EmailNotifier      |
+----------------------------------------------------------+
```

### 4.2 Interface Definitions

```python
from abc import ABC, abstractmethod

class IEmbeddingProvider(ABC):
    # MVP1: OCIGenAIEmbedding (cohere.embed-english-v3.0, 1024-dim)
    # Swap: SelfHostedEmbedding / OpenAIEmbedding
    @abstractmethod
    def embed(self, text: str) -> list[float]:
        """Single text. Input type: SEARCH_DOCUMENT.""" ...
    @abstractmethod
    def embed_batch(self, texts: list[str]) -> list[list[float]]:
        """Multiple texts. Auto-chunks to provider batch limit.""" ...
    @abstractmethod
    def embed_for_search(self, query: str) -> list[float]:
        """Search query. Input type: SEARCH_QUERY (different model path).""" ...
    @property
    @abstractmethod
    def dimensions(self) -> int: ...
    @property
    @abstractmethod
    def model_id(self) -> str: ...

class IVectorDB(ABC):
    # MVP1: WeaviateVectorDB (existing OCI instance)
    # Swap: PineconeVectorDB / PgVectorDB
    @abstractmethod
    def store(self, entry: KBEntry, vector: list[float]) -> str: ...
    @abstractmethod
    def bulk_store(self, entries: list[tuple]) -> list[str]: ...
    @abstractmethod
    def update(self, kb_id: str, updates: dict) -> bool: ...
    @abstractmethod
    def search(self, vector: list[float], top_k: int,
               filters: dict | None) -> list[KBResult]: ...
    @abstractmethod
    def delete(self, kb_id: str) -> bool: ...
    @abstractmethod
    def count(self) -> int: ...

class ILLMProvider(ABC):
    # MVP1: GrokLLM (grok-2-latest, OpenAI-compatible endpoint)
    # Swap: OCIGenAILLM / AzureOpenAILLM / AnthropicClaudeLLM
    @abstractmethod
    def complete(self, prompt: str, parameters: dict) -> LLMResponse: ...
    @abstractmethod
    def health_check(self) -> bool: ...
    @property
    @abstractmethod
    def provider_name(self) -> str: ...

class ITicketingSystem(ABC):
    @abstractmethod
    def normalize(self, raw_payload: dict) -> NormalizedIncident: ...
    @abstractmethod
    def write_back(self, incident_id: str, status: str,
                   resolution_notes: str) -> bool: ...
    @abstractmethod
    def source_system_name(self) -> str: ...

class IActionConnector(ABC):
    # MVP1: KubernetesConnector
    # Swap: AnsibleConnector / CustomHttpConnector
    @abstractmethod
    def can_handle(self, action_type: str) -> bool: ...
    @abstractmethod
    def execute(self, action: ActionRequest) -> ActionResult: ...
    @abstractmethod
    def verify(self, action: ActionRequest) -> HealthStatus: ...

class INotifier(ABC):
    @abstractmethod
    def send(self, notification: Notification) -> bool: ...
    @abstractmethod
    def channel_name(self) -> str: ...
```

### 4.3 Provider Registry

```python
class ProviderRegistry:
    _reg: dict = {}

    @classmethod
    def register(cls, key: str, impl) -> None:
        cls._reg[key] = impl

    @classmethod
    def get(cls, key: str):
        if key not in cls._reg:
            raise ProviderNotConfiguredError(key)
        return cls._reg[key]

    @classmethod
    def bootstrap(cls, config: SystemConfig) -> None:
        """Called once at startup. All wiring lives here only."""

        # Embedding: OCI Gen AI. To swap -> replace OCIGenAIEmbedding
        cls.register("embedding",
            OCIGenAIEmbedding(
                compartment_id = config.oci_compartment_id,
                model_id       = "cohere.embed-english-v3.0",
                endpoint       = config.oci_gen_ai_endpoint,
                auth_type      = "instance_principal"))

        # Vector DB: existing Weaviate on OCI. To swap -> replace WeaviateVectorDB
        cls.register("vector_db",
            WeaviateVectorDB(url=config.weaviate_url,
                             api_key=config.weaviate_api_key))

        # LLM: Grok. To swap -> replace GrokLLM
        cls.register("llm_primary",
            GrokLLM(endpoint=config.grok_base_url,
                    api_key=config.grok_api_key,
                    model=config.grok_model))
        cls.register("llm_secondary",
            GrokLLM(endpoint=config.grok_base_url,
                    api_key=config.grok_api_key,
                    model=config.grok_fallback_model))

        cls.register("source_servicenow", ServiceNowAdapter(config.servicenow))
        cls.register("source_jira",       JiraAdapter(config.jira))
        cls.register("connector_kubernetes",
            KubernetesConnector.from_agent_config("agents/k8s_recycler.md"))
        cls.register("notifier_slack", SlackNotifier(config.slack_webhook))
        cls.register("notifier_email", EmailNotifier(config.smtp))

# Usage in business logic - always via registry:
# embedding_provider = ProviderRegistry.get("embedding")
# vector = embedding_provider.embed(text)
```

### 4.4 Data Transfer Objects

```python
@dataclass
class NormalizedIncident:
    incident_id: str;        external_id: str;       source_system: str
    title: str;              description: str;        severity: str
    category: str;           environment: str;        affected_services: list[str]
    logs: list[LogEntry];    tags: list[str];         metadata: dict
    created_at: datetime

@dataclass
class KBEntry:
    incident_id: str;        title: str;              root_cause: str
    resolution_summary: str; suggested_actions: list[dict]
    applied_actions: list[dict]; tags: list[str]
    severity: str;           category: str;           embedding_text: str
    handler_used: str;       manual_resolution: bool

@dataclass
class KBResult:
    kb_id: str;              incident_id: str;        title: str
    root_cause: str;         resolution_summary: str
    suggested_actions: list[dict];  similarity_score: float

@dataclass
class ActionRequest:
    action_id: str;          action_type: str;        target_resource: str
    target_namespace: str;   parameters: dict;        approved_by: str
    approved_at: datetime;   agent_config_file: str

@dataclass
class ActionResult:
    action_id: str; status: str; detail: str
    executed_at: datetime; rollback_cmd: str | None

@dataclass
class LLMResponse:
    root_cause: str;         impact_assessment: str;  suggested_actions: list[dict]
    confidence_score: float; citations_used: list[str]
    raw_text: str;           model_used: str;         latency_ms: int
```

---
## 5. Agent Configuration via MD Files

Every agent in IMS is configured through a Markdown file. The agent reads its behavior, constraints, tools, and configuration from the MD file at runtime. Changing the MD file changes agent behavior without modifying code.

### 5.1 MD File Structure

```markdown
---
name: <agent-name>
type: <langchain_chain | langgraph_agent | connector>
version: 1.0
enabled: true
---

## Description
Natural language: what this agent does and why.

## Trigger Conditions
When is this agent invoked?

## Tools Available
What connectors or APIs this agent may call.

## Constraints
What this agent is NOT allowed to do - enforced at runtime.

## Configuration
key: value pairs. Env vars resolved via ${VAR_NAME}.

## Input Schema
Expected input fields.

## Output Schema
What the agent returns.
```

### 5.2 Agent Catalogue

| MD File | Type | Framework | Trigger |
|---|---|---|---|
| `agents/embedding_agent.md` | Chain | OCI SDK | Kafka: incidents.new |
| `agents/kb_search_agent.md` | Chain | Weaviate client | After embedding |
| `agents/routing_engine.md` | Chain | Pure Python | After KB search |
| `agents/known_issue_handler.md` | Chain | LangChain | Similarity >= 0.75 |
| `agents/unknown_issue_handler.md` | Chain | LangChain + Grok | Similarity < 0.75 |
| `agents/k8s_recycler.md` | LangGraph Agent | LangGraph | Human-approved action |
| `agents/kb_bulk_loader.md` | Chain | Python + OCI SDK | POST /kb/index/bulk |

### 5.3 agents/embedding_agent.md

```markdown
---
name: embedding_agent
type: langchain_chain
version: 1.0
enabled: true
---

## Description
Generates a semantic embedding vector for an incident by calling the OCI Gen AI
Cohere Embed v3 API. This is a stateless API call - no local model is loaded or
hosted. The agent constructs an embedding text string from incident fields and
sends it to the OCI shared endpoint. Returns a 1024-dimensional float vector.

## Trigger Conditions
Triggered after incident is stored in MongoDB (Kafka: incidents.new).
Also on-demand via POST /api/v1/embeddings/{incident_id}.

## Tools Available
- OCI Gen AI Embedding API (cohere.embed-english-v3.0) via IEmbeddingProvider
- MongoDB read (to fetch incident if only incident_id is provided)

## Constraints
- Must NOT call any LLM - embedding generation only
- Must NOT store the vector locally - pass downstream to kb_search_agent
- Input text capped at 2048 characters (OCI token limit buffer)
- Must log model_id, dimensions, and embedding_text in response for audit

## Configuration
model_id: cohere.embed-english-v3.0
input_type: search_document
dimensions: 1024
max_input_chars: 2048
truncate: END
oci_compartment_id: ${OCI_COMPARTMENT_ID}
oci_endpoint: ${OCI_GEN_AI_ENDPOINT}

## Input Schema
incident_id: string (required)
incident: object (optional - fetched from MongoDB if absent)

## Output Schema
incident_id: string
model_id: string
dimensions: integer
embedding: float[]
embedding_text: string
generated_at: datetime
```

### 5.4 agents/routing_engine.md

```markdown
---
name: routing_engine
type: langchain_chain
version: 1.0
enabled: true
---

## Description
Routes an incident to the correct handler based on the top KB similarity score.
Rule-based decision - no LLM call. Threshold is configurable.

  Score >= similarity_threshold  ->  known_issue_handler
  Score <  similarity_threshold  ->  unknown_issue_handler

## Configuration
similarity_threshold: 0.75

## Input Schema
kb_results: KBResult[]
incident_id: string

## Output Schema
routing_decision: "known_issue" | "unknown_issue"
top_score: float
threshold_used: float
incident_id: string
```

### 5.5 agents/known_issue_handler.md

```markdown
---
name: known_issue_handler
type: langchain_chain
version: 1.0
enabled: true
---

## Description
Handles incidents where KB similarity >= 0.75. Retrieves historical resolution
steps directly from the KB result. The LLM is NOT called for known issues -
saving cost and latency. Presents the matched resolution to the engineer.

## Trigger Conditions
routing_decision == "known_issue" (top KB score >= 0.75).

## Tools Available
- Weaviate Vector DB (read only - to enrich KB result if needed)
- MongoDB read
- No LLM calls permitted

## Constraints
- Must NOT call any LLM
- Human approval is MANDATORY - auto-execution never permitted in MVP1
- Must display similarity score alongside historical resolution
- If engineer rejects, route to unknown_issue_handler

## Configuration
min_display_similarity: 0.75
require_explicit_approval: true
show_source_incident_link: true
```

### 5.6 agents/unknown_issue_handler.md

```markdown
---
name: unknown_issue_handler
type: langchain_chain
version: 1.0
enabled: true
---

## Description
Handles novel incidents where KB similarity < 0.75. Calls the primary LLM (Grok)
with a fully enriched prompt containing the incident, logs, and up to 5 KB
citations. Returns minimum 3 ranked recommendations with confidence scores.
If engineer rejects all, routes to manual_handling - no return to AI loop.

## Trigger Conditions
routing_decision == "unknown_issue" (top KB score < 0.75).
Also triggered if engineer rejects known_issue_handler recommendation.

## Tools Available
- LLM Provider (primary: Grok, fallback: secondary Grok model)
- MongoDB read; Weaviate read (partial KB citations for context)
- LangChain RAG chain

## Constraints
- Must provide MINIMUM 3 ranked recommendations
- Must include confidence_score for each recommendation
- Must NOT auto-execute any action
- Must fall back to secondary LLM automatically on primary failure

## Configuration
min_recommendations: 3
max_recommendations: 5
min_confidence_threshold: 0.50
llm_temperature: 0.2
llm_max_tokens: 1500
prompt_template: incident_analysis_v2
fallback_enabled: true
```

### 5.7 agents/k8s_recycler.md

```markdown
---
name: k8s_recycler
type: langgraph_agent
version: 1.0
enabled: true
---

## Description
MVP1 Kubernetes pod recycle agent. Handles one specific scenario: service1
calls service2, service2 is down (broken-pipe / 503). After human approval,
connects to Kubernetes API, deletes pods of the target deployment (Kubernetes
reschedules), runs a health check, and reports the outcome.

Uses LangGraph because it requires:
- Human approval interrupt (pause execution, wait for engineer, then resume)
- Multi-step flow: request_approval -> execute -> verify -> update
- Retry logic (retry recycle once if health check fails)
- Persistent state for full audit trail of every node transition

## Trigger Conditions
incident.category is infrastructure or kubernetes AND
recommended action_type is "recycle_pod" AND
human notification has been sent

## Tools Available
- Kubernetes API via KubernetesConnector (connectors/kubernetes.md)
- MongoDB write (incident status + audit trail)
- Weaviate write (KB outcome update)
- Notification Service (approval request + completion notification)

## Constraints
- Must NEVER execute without approval_status == "approved"
- Must NOT recycle more than one deployment per incident
- Must perform health check after recycle before marking resolved
- Maximum 1 retry if health check fails
- Approval expires after ${APPROVAL_TIMEOUT_MINUTES} minutes (auto-escalate)
- Denied namespaces: kube-system, kube-public

## Configuration
max_retries: 1
approval_timeout_minutes: 30
health_check_wait_seconds: 30
health_check_retries: 3
kube_context: ${KUBE_CONTEXT}
kube_config_path: ${KUBE_CONFIG_PATH}
allowed_namespaces:
  - production
  - staging
denied_namespaces:
  - kube-system
  - kube-public

## LangGraph State Transitions
request_approval
  -> [approved] -> execute_action -> verify_health
                                         -> [healthy]      -> update_records -> END
                                         -> [degraded]     -> execute_action (retry x1)
                                         -> [retry_failed] -> escalate_failure -> END
  -> [rejected] -> handle_rejection -> END
```

### 5.8 agents/kb_bulk_loader.md

```markdown
---
name: kb_bulk_loader
type: langchain_chain
version: 1.0
enabled: true
---

## Description
Bulk loads historical resolved incidents from any source into the Weaviate KB.
Accepts a batch of normalised incident records, generates embeddings via OCI
Gen AI (batched at 96 per API call), and stores them in Weaviate. Tracks
progress per batch and reports failures without blocking the full load.

Used for: initial KB seeding before go-live, periodic re-enrichment, full reindex.

## Trigger Conditions
POST /api/v1/kb/index/bulk
POST /api/v1/kb/index/reindex (full reindex mode - reads from MongoDB)

## Tools Available
- OCI Gen AI Embedding API (IEmbeddingProvider - batch mode, SEARCH_DOCUMENT)
- Weaviate Vector DB (IVectorDB - bulk_store)
- MongoDB read (for reindex: fetch all resolved incidents)

## Constraints
- Must NOT overwrite existing entries unless overwrite: true flag is set
- Duplicate detection via external_id + source_system combination
- Max 500 records per API call (enforced at ingestion layer)
- Must report per-record failure without stopping the entire batch
- Must log embedding_model and timestamp per entry for audit

## Configuration
batch_size_embed: 96
batch_size_weaviate: 100
duplicate_check: true
overwrite_existing: false
max_records_per_request: 500
progress_report_interval: 100
```

### 5.9 Agent Config Loader

```python
import yaml, re, os
from pathlib import Path

class AgentConfig:
    def __init__(self, path: str):
        raw  = Path(path).read_text()
        fm   = re.match(r"^---\n(.*?)\n---", raw, re.DOTALL)
        self._fm       = yaml.safe_load(fm.group(1)) if fm else {}
        self._sections = {}
        parts = re.split(r"^## (.+)$", raw, flags=re.MULTILINE)
        for i in range(1, len(parts), 2):
            self._sections[parts[i].strip().lower()] = parts[i+1].strip()

    def get(self, key: str, default=None):
        text  = self._sections.get("configuration", "")
        match = re.search(rf"^{key}:\s*(.+)$", text, re.MULTILINE)
        if match:
            val = match.group(1).strip()
            # Resolve ${ENV_VAR} references
            val = re.sub(r"\$\{(\w+)\}", lambda m: os.environ.get(m.group(1), ""), val)
            return _auto_cast(val)
        return default

    @property
    def name(self)       -> str:  return self._fm.get("name", "unknown")
    @property
    def enabled(self)    -> bool: return self._fm.get("enabled", True)
    @property
    def agent_type(self) -> str:  return self._fm.get("type", "langchain_chain")

    def constraints(self) -> list:
        return [line.lstrip("- ").strip()
                for line in self._sections.get("constraints","").splitlines()
                if line.strip().startswith("-")]
```

---
## 6. Connector Architecture

### 6.1 Connector Registry

| Connector File | Interface | MVP1 | Purpose |
|---|---|---|---|
| `connectors/oci_genai.md` | IEmbeddingProvider | Yes | Embed via OCI Gen AI Cohere API |
| `connectors/weaviate.md` | IVectorDB | Yes | Store/search KB (existing OCI instance) |
| `connectors/grok_llm.md` | ILLMProvider | Yes | LLM inference via Grok |
| `connectors/kubernetes.md` | IActionConnector | Yes (one scenario) | Pod recycle, scale, health check |
| `connectors/servicenow.md` | ITicketingSystem | Yes | Normalize + write-back to ServiceNow |
| `connectors/jira.md` | ITicketingSystem | Yes | Normalize + write-back to Jira |
| `connectors/slack.md` | INotifier | Yes | Approval requests + status updates |
| `connectors/email.md` | INotifier | Yes | Email notifications |
| `connectors/oci_gen_ai_llm.md` | ILLMProvider | Phase 2 | OCI Gen AI Cohere Command LLM |
| `connectors/azure_openai.md` | ILLMProvider | Phase 2 | Azure OpenAI LLM |

### 6.2 Kubernetes Connector

```python
from kubernetes import client, config as kube_config

class KubernetesConnector(IActionConnector):

    @classmethod
    def from_agent_config(cls, md_path: str) -> "KubernetesConnector":
        return cls(AgentConfig(md_path))

    def __init__(self, cfg: AgentConfig):
        self._cfg = cfg
        kube_config.load_kube_config(
            config_file=cfg.get("kube_config_path"),
            context=cfg.get("kube_context"))
        self._v1   = client.CoreV1Api()
        self._apps = client.AppsV1Api()

    def can_handle(self, action_type: str) -> bool:
        return action_type in {"recycle_pod", "scale_deployment", "restart_deployment"}

    def execute(self, action: ActionRequest) -> ActionResult:
        self._check_namespace(action.target_namespace)
        dispatch = {
            "recycle_pod":       self._recycle_pod,
            "scale_deployment":  self._scale_deployment,
            "restart_deployment":self._restart_deployment
        }
        return dispatch[action.action_type](action)

    def _recycle_pod(self, action: ActionRequest) -> ActionResult:
        pods = self._v1.list_namespaced_pod(
            namespace=action.target_namespace,
            label_selector=f"app={action.target_resource}").items
        for pod in pods:
            self._v1.delete_namespaced_pod(
                name=pod.metadata.name,
                namespace=action.target_namespace,
                grace_period_seconds=self._cfg.get("pod_restart_grace_period_seconds", 30))
        return ActionResult(
            action_id=action.action_id, status="success",
            detail=f"{len(pods)} pods deleted in {action.target_namespace}/{action.target_resource}. Kubernetes will reschedule.",
            executed_at=datetime.utcnow(), rollback_cmd=None)

    def _scale_deployment(self, action: ActionRequest) -> ActionResult:
        replicas = action.parameters.get("replicas", 2)
        self._apps.patch_namespaced_deployment_scale(
            name=action.target_resource,
            namespace=action.target_namespace,
            body={"spec": {"replicas": replicas}})
        return ActionResult(
            action_id=action.action_id, status="success",
            detail=f"Scaled {action.target_resource} to {replicas} replicas",
            executed_at=datetime.utcnow(),
            rollback_cmd=f"kubectl scale deploy/{action.target_resource} --replicas=<prev> -n {action.target_namespace}")

    def verify(self, action: ActionRequest) -> HealthStatus:
        import time
        for _ in range(self._cfg.get("health_check_retries", 3)):
            time.sleep(self._cfg.get("health_check_interval_seconds", 10))
            pods = self._v1.list_namespaced_pod(
                namespace=action.target_namespace,
                label_selector=f"app={action.target_resource}").items
            if pods and all(p.status.phase == "Running" for p in pods):
                return HealthStatus(status="healthy", checked_at=datetime.utcnow())
        return HealthStatus(status="degraded", checked_at=datetime.utcnow())

    def _check_namespace(self, ns: str):
        denied  = self._cfg.get("denied_namespaces") or []
        allowed = self._cfg.get("allowed_namespaces") or []
        if ns in denied or (allowed and ns not in allowed):
            raise NamespaceDeniedError(
                f"Namespace '{ns}' not permitted by k8s_recycler.md config")
```

### 6.3 OCI Gen AI Embedding Connector

```python
import oci
from oci.generative_ai_inference import GenerativeAiInferenceClient
from oci.generative_ai_inference.models import EmbedTextDetails, OnDemandServingMode

class OCIGenAIEmbedding(IEmbeddingProvider):

    def __init__(self, compartment_id: str, model_id: str,
                 endpoint: str, auth_type: str = "instance_principal"):
        self._compartment_id = compartment_id
        self._model_id       = model_id
        if auth_type == "instance_principal":
            signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
            self._client = GenerativeAiInferenceClient(
                config={}, signer=signer, service_endpoint=endpoint)
        else:
            self._client = GenerativeAiInferenceClient(
                config=oci.config.from_file(), service_endpoint=endpoint)

    def embed(self, text: str) -> list[float]:
        return self.embed_batch([text])[0]

    def embed_for_search(self, query: str) -> list[float]:
        """Search queries use SEARCH_QUERY input type."""
        details = EmbedTextDetails(
            inputs=[query],
            serving_mode=OnDemandServingMode(model_id=self._model_id),
            compartment_id=self._compartment_id,
            input_type=EmbedTextDetails.INPUT_TYPE_SEARCH_QUERY,
            truncate=EmbedTextDetails.TRUNCATE_END)
        return self._client.embed_text(details).data.embeddings[0]

    def embed_batch(self, texts: list[str]) -> list[list[float]]:
        """Auto-chunks batches > 96 (OCI limit per API call)."""
        all_vectors = []
        for i in range(0, len(texts), 96):
            chunk   = texts[i:i+96]
            details = EmbedTextDetails(
                inputs=chunk,
                serving_mode=OnDemandServingMode(model_id=self._model_id),
                compartment_id=self._compartment_id,
                input_type=EmbedTextDetails.INPUT_TYPE_SEARCH_DOCUMENT,
                truncate=EmbedTextDetails.TRUNCATE_END)
            all_vectors.extend(
                self._client.embed_text(details).data.embeddings)
        return all_vectors

    @property
    def dimensions(self) -> int: return 1024
    @property
    def model_id(self)   -> str: return self._model_id
```

### 6.4 Grok LLM Connector

```python
from langchain_openai import ChatOpenAI

class GrokLLM(ILLMProvider):
    """
    Grok exposes an OpenAI-compatible API.
    LangChain ChatOpenAI works with a custom base_url.
    To swap to OCI Gen AI or Azure OpenAI: replace this class only.
    """
    def __init__(self, endpoint: str, api_key: str, model: str):
        self._model_name = model
        self._llm = ChatOpenAI(
            base_url=endpoint, api_key=api_key,
            model=model, temperature=0.2, max_tokens=1500, timeout=30)

    def complete(self, prompt: str, parameters: dict = None) -> LLMResponse:
        import time
        t0  = time.time()
        raw = self._llm.invoke(prompt)
        return LLMResponse(
            raw_text=raw.content, model_used=self._model_name,
            latency_ms=int((time.time()-t0)*1000),
            root_cause="", impact_assessment="",
            suggested_actions=[], confidence_score=0.0, citations_used=[])

    def health_check(self) -> bool:
        try: self._llm.invoke("ping"); return True
        except Exception: return False

    @property
    def provider_name(self) -> str: return "grok"
```

### 6.5 Source System Adapters

```python
class ServiceNowAdapter(ITicketingSystem):

    def normalize(self, raw: dict) -> NormalizedIncident:
        severity_map = {"1": "P1", "2": "P2", "3": "P3", "4": "P4"}
        return NormalizedIncident(
            incident_id       = f"ims-{generate_id()}",
            external_id       = raw["number"],
            source_system     = "servicenow",
            title             = raw["short_description"],
            description       = raw["description"],
            severity          = severity_map.get(raw["priority"], "P3"),
            category          = self._map_category(raw["category"]),
            environment       = raw.get("u_environment", "production"),
            affected_services = raw.get("u_affected_services", "").split(","),
            logs              = self._extract_logs(raw.get("work_notes", "")),
            tags              = raw.get("u_tags", "").split(","),
            metadata          = {
                "source_url": f"{self._base_url}/incident.do?sys_id={raw['sys_id']}",
                "source_created_at": raw["sys_created_on"],
                "custom_fields": raw},
            created_at        = datetime.utcnow())

    def write_back(self, incident_id: str, status: str, notes: str) -> bool:
        incident = get_incident(incident_id)
        resp = self._sn_client.patch(
            f"/api/now/table/incident/{incident['metadata']['sys_id']}",
            json={"state": self._map_status(status),
                  "close_notes": notes,
                  "u_ims_incident_id": incident_id,
                  "u_resolved_by": "IMS-AutoResolution"})
        return resp.status_code == 200

    def source_system_name(self) -> str: return "servicenow"


class JiraAdapter(ITicketingSystem):

    def normalize(self, raw: dict) -> NormalizedIncident:
        f = raw["fields"]
        priority_map = {"Highest": "P1", "High": "P2", "Medium": "P3", "Low": "P4"}
        return NormalizedIncident(
            incident_id       = f"ims-{generate_id()}",
            external_id       = raw["key"],
            source_system     = "jira",
            title             = f["summary"],
            description       = f.get("description", ""),
            severity          = priority_map.get(f["priority"]["name"], "P3"),
            category          = self._map_issue_type(f["issuetype"]["name"]),
            environment       = f.get("environment", "production"),
            affected_services = self._extract_services(f),
            logs              = self._extract_logs(f),
            tags              = f.get("labels", []),
            metadata          = {
                "source_url": f"{self._base_url}/browse/{raw['key']}",
                "custom_fields": f},
            created_at        = datetime.utcnow())

    def write_back(self, incident_id: str, status: str, notes: str) -> bool:
        incident = get_incident(incident_id)
        key      = incident["external_id"]
        tid      = self._get_transition_id(key, "Done")
        self._jira_client.post(
            f"/rest/api/3/issue/{key}/transitions",
            json={"transition": {"id": tid}})
        self._jira_client.post(
            f"/rest/api/3/issue/{key}/comment",
            json={"body": {"type": "doc", "content": [
                {"type": "paragraph", "content": [
                    {"type": "text", "text": f"[IMS] {notes}"}]}]}})
        return True

    def source_system_name(self) -> str: return "jira"
```

---
## 7. API Specification

### 7.1 API Overview Table

| # | Method | Endpoint | Service | Description |
|---|---|---|---|---|
| 0 | POST | `/api/v1/incidents/analyze` | Facade | MVP1 combined synchronous endpoint |
| 1 | POST | `/api/v1/incidents` | Ingestion | Push single incident |
| 2 | POST | `/api/v1/incidents/bulk` | Ingestion | Push up to 50 incidents |
| 3 | PUT | `/api/v1/incidents/{incident_id}` | Ingestion | Update existing incident |
| 4 | GET | `/api/v1/incidents/{incident_id}` | Ingestion | Retrieve incident with full analysis |
| 5 | POST | `/api/v1/store` | Storage | Persist raw incident to MongoDB |
| 6 | PUT | `/api/v1/store/{incident_id}` | Storage | Update MongoDB incident record |
| 7 | POST | `/api/v1/embeddings/{incident_id}` | Embedding | Generate embedding via OCI Gen AI API |
| 8 | POST | `/api/v1/kb/entries` | Vector DB | Store single entry in Weaviate |
| 9 | PUT | `/api/v1/kb/entries/{id}` | Vector DB | Update Weaviate KB entry |
| 10 | POST | `/api/v1/kb/entries/search` | Vector DB | Hybrid semantic search - top-K |
| 11 | POST | `/api/v1/kb/index/bulk` | Historical Load | Bulk index historical incidents |
| 12 | POST | `/api/v1/kb/index/reindex` | Historical Load | Full reindex from MongoDB |
| 13 | GET | `/api/v1/kb/index/status` | Historical Load | KB index coverage and health |
| 14 | POST | `/api/v1/analyzer/primary` | LLM Inference | Primary Grok LLM inference |
| 15 | POST | `/api/v1/analyzer/secondary` | LLM Inference | Secondary Grok fallback |
| 16 | POST | `/api/v1/agents/orchestrator/incidents` | Auto-Healer | Full LangGraph orchestrator (Phase 2) |
| 17 | POST | `/api/v1/agents/http` | Auto-Healer | K8s HTTP agent - execute action (MVP1) |
| 18 | POST | `/api/v1/incidents/notifications` | Notifications | Create notification |
| 19 | PUT | `/api/v1/incidents/notifications/{id}` | Notifications | Acknowledge or update notification |
| 20 | GET | `/api/v1/incidents/notifications/{id}` | Notifications | Retrieve notification detail |
| 21 | POST | `/api/v1/incidents/{incident_id}/sync` | Write-Back | Sync resolution to source system |

---

### 7.2 Facade Endpoint

#### POST `/api/v1/incidents/analyze`

MVP1 combined endpoint. Internally chains: normalize -> store -> embed -> search -> route -> handle -> guardrails -> respond. Synchronous response - caller waits for recommendations.

**Request Body:**
```json
{
  "source_system": "servicenow",
  "external_id": "INC0012345",
  "title": "Database connection pool exhausted in payment-service",
  "description": "Production payment service failing with JDBC connection timeout. Users unable to complete checkout.",
  "severity": "P1",
  "category": "infrastructure",
  "sub_category": "database",
  "environment": "production",
  "affected_services": ["payment-service", "order-service"],
  "affected_region": "ap-mumbai-1",
  "tags": ["database", "connection-pool", "p1"],
  "metadata": {
    "source_url": "https://company.servicenow.com/incident.do?sys_id=abc123",
    "source_created_at": "2026-05-21T09:00:00Z",
    "custom_fields": {}
  },
  "logs": [
    {
      "log_id": "log-001",
      "timestamp": "2026-05-21T08:59:45Z",
      "level": "ERROR",
      "source": "payment-service",
      "message": "HikariPool-1 - Connection is not available, request timed out after 30000ms",
      "host": "payment-pod-7d9f4-abc",
      "trace_id": "abc123xyz"
    }
  ]
}
```

**Response `200 OK`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "routing_decision": "known_issue",
  "top_kb_similarity": 0.91,
  "handler": "known_issue_handler",
  "recommendations": [
    {
      "rank": 1,
      "action_type": "recycle_pod",
      "target_resource": "payment-service",
      "target_namespace": "production",
      "parameters": {},
      "confidence": 0.91,
      "rationale": "Identical issue INC0009876 resolved via pod recycle (similarity: 0.91)",
      "source_kb_id": "kb-uuid-001",
      "auto_exec_permitted": false
    },
    {
      "rank": 2,
      "action_type": "scale_deployment",
      "target_resource": "payment-service",
      "target_namespace": "production",
      "parameters": {"replicas": 5},
      "confidence": 0.87,
      "rationale": "Scale up to handle traffic spike post-recycle",
      "source_kb_id": "kb-uuid-001",
      "auto_exec_permitted": false
    }
  ],
  "guardrail_passed": true,
  "guardrail_warnings": [],
  "requires_human_approval": true,
  "kb_entry_id": "kb-uuid-009",
  "embedding_model": "cohere.embed-english-v3.0",
  "processing_ms": 2340
}
```

**Response `422 Unprocessable Entity`:**
```json
{
  "detail": [
    {"loc": ["body", "severity"], "msg": "field required", "type": "value_error.missing"}
  ]
}
```

---

### 7.3 Ingestion APIs

#### POST `/api/v1/incidents`

Push a single incident into the system.

**Request Body:** Same schema as facade endpoint above.

**Response `201 Created`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "status": "received",
  "created_at": "2026-05-21T09:12:00Z",
  "message": "Incident received and queued for processing"
}
```

**Response `400 Bad Request`:**
```json
{
  "error": "validation_failed",
  "message": "severity must be one of P1, P2, P3, P4",
  "field": "severity",
  "received_value": "CRITICAL"
}
```

---

#### POST `/api/v1/incidents/bulk`

Push up to 50 incidents in a single request.

**Request Body:**
```json
{
  "batch_id": "batch-20260521-001",
  "incidents": [
    {
      "source_system": "servicenow",
      "external_id": "INC0012345",
      "title": "DB connection pool exhausted",
      "severity": "P1",
      "category": "infrastructure"
    },
    {
      "source_system": "jira",
      "external_id": "OPS-4567",
      "title": "Payment service 503 errors",
      "severity": "P2",
      "category": "application"
    }
  ]
}
```

**Response `202 Accepted`:**
```json
{
  "batch_id": "batch-20260521-001",
  "total_received": 50,
  "accepted": 48,
  "rejected": 2,
  "processing_status": "queued",
  "errors": [
    {
      "index": 12,
      "external_id": "INC0012356",
      "reason": "Missing required field: severity"
    },
    {
      "index": 33,
      "external_id": "INC0012377",
      "reason": "Duplicate: external_id already exists for source_system servicenow"
    }
  ]
}
```

**Response `413 Payload Too Large`:**
```json
{
  "error": "batch_too_large",
  "message": "Maximum 50 incidents per bulk request. Received: 67"
}
```

---

#### PUT `/api/v1/incidents/{incident_id}`

Update an existing incident - status, assignee, resolution notes, etc.

**Path Parameter:** `incident_id` - IMS internal ID (e.g. `ims-20260521-a3f9c`)

**Request Body:**
```json
{
  "status": "in_progress",
  "assignee": "sre-team",
  "resolution_notes": "Investigating connection pool settings",
  "updated_by": "engineer@company.com",
  "tags": ["database", "connection-pool", "p1", "investigating"]
}
```

**Response `200 OK`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "status": "in_progress",
  "updated_at": "2026-05-21T09:20:00Z",
  "message": "Incident updated successfully"
}
```

**Response `404 Not Found`:**
```json
{
  "error": "not_found",
  "message": "Incident ims-20260521-xxxxx not found"
}
```

---

#### GET `/api/v1/incidents/{incident_id}`

Retrieve full incident record including analysis, actions, and audit trail.

**Path Parameter:** `incident_id` - IMS internal ID

**Response `200 OK`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "external_id": "INC0012345",
  "source_system": "servicenow",
  "title": "Database connection pool exhausted in payment-service",
  "severity": "P1",
  "category": "infrastructure",
  "environment": "production",
  "status": "resolved",
  "routing_decision": "known_issue",
  "top_kb_similarity": 0.91,
  "handler_used": "known_issue_handler",
  "affected_services": ["payment-service", "order-service"],
  "tags": ["database", "connection-pool", "p1"],
  "analysis": {
    "root_cause": "Connection pool size (10) insufficient for traffic spike (3x normal load)",
    "impact_assessment": "Payment processing degraded for ~2000 users in AP region",
    "confidence_score": 0.91,
    "suggested_actions": [
      {
        "rank": 1,
        "action_type": "recycle_pod",
        "target_resource": "payment-service",
        "target_namespace": "production",
        "confidence": 0.91,
        "auto_exec_permitted": false
      }
    ],
    "citations": ["kb-uuid-001", "kb-uuid-003"],
    "analyzed_at": "2026-05-21T09:12:30Z"
  },
  "auto_heal_actions": [
    {
      "action_id": "act-001",
      "action_type": "recycle_pod",
      "status": "executed",
      "approved_by": "sre-lead@company.com",
      "approved_at": "2026-05-21T09:15:00Z",
      "executed_at": "2026-05-21T09:15:45Z",
      "result": "success",
      "result_detail": "3 pods recycled in production/payment-service. Kubernetes rescheduled."
    }
  ],
  "audit_trail": [
    {
      "timestamp": "2026-05-21T09:12:00Z",
      "action": "created",
      "performed_by": "ingestion-service",
      "details": "Incident received via POST /api/v1/incidents/analyze"
    },
    {
      "timestamp": "2026-05-21T09:12:05Z",
      "action": "routed",
      "performed_by": "routing-engine",
      "details": "known_issue (score=0.91, threshold=0.75)"
    },
    {
      "timestamp": "2026-05-21T09:15:00Z",
      "action": "approved",
      "performed_by": "sre-lead@company.com",
      "details": "Action act-001 (recycle_pod) approved"
    },
    {
      "timestamp": "2026-05-21T09:15:45Z",
      "action": "executed",
      "performed_by": "k8s-recycler-agent",
      "details": "Pod recycle completed. Health check: healthy."
    }
  ],
  "resolution_notes": "Connection pool exhaustion resolved via pod recycle.",
  "resolved_at": "2026-05-21T09:16:00Z",
  "created_at": "2026-05-21T09:12:00Z",
  "updated_at": "2026-05-21T09:16:30Z"
}
```

---

### 7.4 Storage APIs

#### POST `/api/v1/store`

Persist raw incident document to MongoDB as-is.

**Request Body:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "raw_payload": { },
  "normalized_incident": { },
  "source_system": "servicenow"
}
```

**Response `201 Created`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "mongo_id": "664f9a3b2e1a4c0012345678",
  "stored_at": "2026-05-21T09:12:01Z"
}
```

---

#### PUT `/api/v1/store/{incident_id}`

Update any fields on a MongoDB incident document. Full audit trail preserved via versioned `audit_trail` array - no overwrite of history.

**Request Body:**
```json
{
  "status": "analyzing",
  "analysis": {
    "root_cause": "Connection pool exhausted",
    "confidence_score": 0.91,
    "suggested_actions": []
  },
  "updated_by": "analysis-engine",
  "audit_entry": {
    "action": "analysis_complete",
    "details": "LLM analysis stored"
  }
}
```

**Response `200 OK`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "updated_at": "2026-05-21T09:12:30Z",
  "fields_updated": ["status", "analysis"]
}
```

---

### 7.5 Embedding API

#### POST `/api/v1/embeddings/{incident_id}`

Trigger embedding generation for a stored incident. Reads from MongoDB, builds embedding text, calls OCI Gen AI Cohere Embed v3 API, returns the vector. Does not store the vector - the caller (or Kafka consumer) passes it to the KB service.

**Path Parameter:** `incident_id`

**Request Body:** _(optional)_
```json
{
  "force_regenerate": false
}
```

**Response `200 OK`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "model_id": "cohere.embed-english-v3.0",
  "dimensions": 1024,
  "embedding": [0.021, -0.134, 0.089, "...1024 values total..."],
  "embedding_text": "Title: Database connection pool exhausted\nCategory: infrastructure\nSeverity: P1\nDescription: Production payment service failing...",
  "input_type": "search_document",
  "generated_at": "2026-05-21T09:12:05Z",
  "latency_ms": 234
}
```

**Response `404 Not Found`:**
```json
{
  "error": "not_found",
  "message": "Incident ims-20260521-xxxxx not found in MongoDB"
}
```

---

### 7.6 Knowledge Base APIs

#### POST `/api/v1/kb/entries`

Store a single KB entry (incident + analysis + resolution) in Weaviate. Called after incident resolution or after LLM analysis completes.

**Request Body:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "vector": [0.021, -0.134, 0.089, "...1024 values..."],
  "entry": {
    "title": "DB connection pool exhausted - payment-service",
    "root_cause": "Connection pool size insufficient for traffic spike",
    "resolution_summary": "Pod recycle + scale-up resolved the issue",
    "suggested_actions": [
      {"action_type": "recycle_pod", "target_resource": "payment-service"},
      {"action_type": "scale_deployment", "parameters": {"replicas": 5}}
    ],
    "applied_actions": [
      {"action_type": "recycle_pod", "status": "success"}
    ],
    "severity": "P1",
    "category": "infrastructure",
    "affected_services": ["payment-service"],
    "tags": ["database", "connection-pool"],
    "handler_used": "known_issue_handler",
    "manual_resolution": false,
    "embedding_text": "Title: DB connection pool...",
    "embedding_model": "cohere.embed-english-v3.0",
    "confidence_score": 0.91,
    "resolved_at": "2026-05-21T09:16:00Z"
  }
}
```

**Response `201 Created`:**
```json
{
  "kb_id": "weaviate-uuid-abc123",
  "incident_id": "ims-20260521-a3f9c",
  "created_at": "2026-05-21T09:16:05Z"
}
```

---

#### PUT `/api/v1/kb/entries/{id}`

Update an existing KB entry after resolution outcome is known - applied actions, resolution summary, final confidence.

**Path Parameter:** `id` - Weaviate UUID

**Request Body:**
```json
{
  "resolution_summary": "Pod recycle resolved connection pool exhaustion within 60 seconds",
  "applied_actions": [
    {"action_type": "recycle_pod", "status": "success",
     "detail": "3 pods recycled, all Running within 45 seconds"}
  ],
  "handler_used": "known_issue_handler",
  "manual_resolution": false,
  "resolved_at": "2026-05-21T09:16:00Z",
  "confidence_score": 0.91
}
```

**Response `200 OK`:**
```json
{
  "kb_id": "weaviate-uuid-abc123",
  "updated_at": "2026-05-21T09:16:10Z"
}
```

---

#### POST `/api/v1/kb/entries/search`

Hybrid semantic search using the query vector and optional filters. Returns top-K results with similarity scores. Used by the routing engine to decide Known vs Unknown path.

**Request Body:**
```json
{
  "query_vector": [0.021, -0.134, 0.089, "...1024 values..."],
  "top_k": 5,
  "filters": {
    "category": "infrastructure",
    "severity": "P1"
  },
  "hybrid_alpha": 0.75
}
```

**Response `200 OK`:**
```json
{
  "results": [
    {
      "kb_id": "weaviate-uuid-001",
      "incident_id": "ims-20260101-x1y2z",
      "title": "DB connection pool exhaustion - payment-service - Jan 2026",
      "root_cause": "Connection pool size 10 insufficient during Black Friday traffic",
      "resolution_summary": "Recycled pods + scaled deployment to 5 replicas",
      "suggested_actions": [
        {"action_type": "recycle_pod", "target_resource": "payment-service"},
        {"action_type": "scale_deployment", "parameters": {"replicas": 5}}
      ],
      "similarity_score": 0.94,
      "distance": 0.06
    },
    {
      "kb_id": "weaviate-uuid-003",
      "incident_id": "ims-20260315-b3c4d",
      "title": "JDBC timeout in checkout service",
      "root_cause": "Max pool size reached during campaign traffic",
      "resolution_summary": "Increased max-pool-size config + deployment restart",
      "suggested_actions": [
        {"action_type": "update_configmap", "parameters": {"max_pool_size": 25}},
        {"action_type": "restart_deployment", "target_resource": "checkout-service"}
      ],
      "similarity_score": 0.81,
      "distance": 0.19
    }
  ],
  "top_score": 0.94,
  "routing_decision": "known_issue",
  "search_latency_ms": 87
}
```

---

### 7.7 Historical Data Load APIs

These three endpoints enable seeding and maintaining the Weaviate KB with historical resolved incidents. Without data in Weaviate, every incident routes as "unknown" regardless of similarity threshold.

---

#### POST `/api/v1/kb/index/bulk`

Bulk index historical resolved incidents into the Weaviate KB. Accepts up to 500 records per call. Generates embeddings via OCI Gen AI in batches of 96. Reports per-record failures without aborting the entire batch.

**Request Body:**
```json
{
  "batch_id": "historical-load-2026-05-21",
  "source_system": "servicenow",
  "overwrite": false,
  "incidents": [
    {
      "external_id": "INC0009876",
      "title": "DB connection pool exhausted - payment-service - Jan 2026",
      "description": "Payment service JDBC pool exhausted during Black Friday traffic spike",
      "severity": "P1",
      "category": "infrastructure",
      "environment": "production",
      "affected_services": ["payment-service"],
      "tags": ["database", "connection-pool", "black-friday"],
      "root_cause": "Connection pool size 10 insufficient for 3x normal traffic",
      "resolution_summary": "Recycled pods + scaled to 5 replicas. Resolved in 4 minutes.",
      "applied_actions": [
        {"action_type": "recycle_pod",      "target_resource": "payment-service", "status": "success"},
        {"action_type": "scale_deployment", "target_resource": "payment-service",
         "parameters": {"replicas": 5},    "status": "success"}
      ],
      "resolved_at": "2026-01-15T14:22:00Z"
    }
  ]
}
```

**Response `202 Accepted`:**
```json
{
  "job_id": "bulk-job-20260521-001",
  "batch_id": "historical-load-2026-05-21",
  "total": 1,
  "indexed": 1,
  "skipped_duplicates": 0,
  "failed": 0,
  "failures": [],
  "status": "completed",
  "embedding_model": "cohere.embed-english-v3.0",
  "processing_ms": 1820
}
```

**Response with partial failures:**
```json
{
  "job_id": "bulk-job-20260521-002",
  "batch_id": "historical-load-2026-05-21",
  "total": 500,
  "indexed": 487,
  "skipped_duplicates": 8,
  "failed": 5,
  "failures": [
    {"index": 42, "external_id": "INC0008921", "reason": "Missing required field: title"},
    {"index": 99, "external_id": "INC0008978", "reason": "OCI embedding API timeout - retry recommended"}
  ],
  "status": "partial",
  "embedding_model": "cohere.embed-english-v3.0",
  "processing_ms": 48320
}
```

**Response `413 Payload Too Large`:**
```json
{
  "error": "batch_too_large",
  "message": "Maximum 500 incidents per bulk request. Received: 712. Split into multiple calls."
}
```

---

#### POST `/api/v1/kb/index/reindex`

Full reindex of the Weaviate KB from MongoDB. Reads all resolved incidents from MongoDB, regenerates embeddings with the current model, and overwrites Weaviate entries. Used when the embedding model changes or when KB entries need refreshing.

**Request Body:**
```json
{
  "mode": "full",
  "filters": {
    "status": ["resolved", "closed"],
    "source_system": null,
    "from_date": null,
    "to_date": null
  },
  "overwrite": true,
  "dry_run": false
}
```

**Response `202 Accepted` (async - long-running):**
```json
{
  "job_id": "reindex-job-20260521-001",
  "mode": "full",
  "estimated_records": 3420,
  "status": "running",
  "started_at": "2026-05-21T10:00:00Z",
  "poll_url": "/api/v1/kb/index/status?job_id=reindex-job-20260521-001",
  "message": "Reindex started. Poll status endpoint for progress."
}
```

---

#### GET `/api/v1/kb/index/status`

Returns current KB index coverage, entry count, last index timestamp, and job status if a job_id is provided.

**Query Parameters:** `job_id` (optional)

**Response `200 OK` (without job_id - overall KB status):**
```json
{
  "kb_class": "IncidentKB",
  "weaviate_url": "http://weaviate-oci-ip:8080",
  "total_entries": 3420,
  "entries_by_source": {
    "servicenow": 2100,
    "jira": 1200,
    "custom": 120
  },
  "entries_by_category": {
    "infrastructure": 1450,
    "application": 980,
    "database": 620,
    "network": 370
  },
  "entries_by_severity": {
    "P1": 430,
    "P2": 890,
    "P3": 1560,
    "P4": 540
  },
  "last_indexed_at": "2026-05-21T09:30:00Z",
  "embedding_model": "cohere.embed-english-v3.0",
  "index_health": "healthy",
  "vector_dimensions": 1024
}
```

**Response `200 OK` (with job_id - job progress):**
```json
{
  "job_id": "reindex-job-20260521-001",
  "status": "running",
  "total": 3420,
  "processed": 1890,
  "indexed": 1885,
  "failed": 5,
  "progress_pct": 55.3,
  "started_at": "2026-05-21T10:00:00Z",
  "estimated_completion": "2026-05-21T10:08:00Z",
  "failures": [
    {"mongo_id": "664f9a3b...", "external_id": "INC0007234", "reason": "Embedding API timeout"}
  ]
}
```

---

### 7.8 LLM Inference APIs

#### POST `/api/v1/analyzer/primary`

Send contextualized prompt to the primary Grok LLM endpoint. On failure or timeout, the Unknown Issue Handler automatically falls back to `/analyzer/secondary`. Not called for known issues (similarity >= 0.75).

**Request Body:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "context": {
    "incident": {
      "incident_id": "ims-20260521-a3f9c",
      "title": "Novel memory OOM in order-processing-service",
      "severity": "P2",
      "category": "application",
      "description": "Order processing service dying with OOM kill at 2 AM daily",
      "error_logs": ["java.lang.OutOfMemoryError: Java heap space", "GC overhead limit exceeded"]
    },
    "citations": [
      {
        "citation_number": 1,
        "kb_id": "kb-uuid-002",
        "incident_title": "Memory leak in batch processor - March 2026",
        "root_cause": "Unclosed DB cursors accumulating in heap",
        "resolution": "Increased JVM heap + fixed cursor closure in finally block",
        "similarity": 0.62
      }
    ]
  },
  "prompt_template": "incident_analysis_v2",
  "parameters": {
    "temperature": 0.2,
    "max_tokens": 1500
  }
}
```

**Response `200 OK`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "analysis": {
    "root_cause": "Memory leak in order-processing-service due to unclosed batch cursors accumulating across nightly batch runs",
    "impact_assessment": "Nightly batch orders failing. Approximately 4000 orders queued and delayed.",
    "suggested_actions": [
      {
        "rank": 1,
        "action_type": "restart_deployment",
        "target_resource": "order-processing-service",
        "target_namespace": "production",
        "parameters": {},
        "rationale": "Immediate relief - clear accumulated heap. Not a permanent fix.",
        "confidence": 0.84,
        "auto_exec_permitted": false
      },
      {
        "rank": 2,
        "action_type": "scale_up",
        "target_resource": "order-processing-service",
        "target_namespace": "production",
        "parameters": {"replicas": 4},
        "rationale": "Distribute batch load across more replicas to reduce per-pod memory",
        "confidence": 0.71,
        "auto_exec_permitted": false
      },
      {
        "rank": 3,
        "action_type": "investigate",
        "target_resource": "order-processing-service",
        "parameters": {"check": "batch cursor closure in finally blocks"},
        "rationale": "Root cause fix: unclosed cursors per citation from March 2026 incident",
        "confidence": 0.68,
        "auto_exec_permitted": false
      }
    ],
    "confidence_score": 0.76,
    "citations_used": ["kb-uuid-002"]
  },
  "model_used": "grok-2-latest",
  "provider": "grok",
  "latency_ms": 1840
}
```

**Response `503 Service Unavailable`:**
```json
{
  "error": "llm_unavailable",
  "provider": "grok_primary",
  "message": "Primary LLM endpoint unreachable. Retry with /analyzer/secondary.",
  "retry_with": "/api/v1/analyzer/secondary"
}
```

---

#### POST `/api/v1/analyzer/secondary`

Secondary Grok fallback endpoint. Same request and response schema as primary. Called automatically by Unknown Issue Handler when primary fails.

---

### 7.9 Auto-Healer APIs

#### POST `/api/v1/agents/orchestrator/incidents`

Trigger the full LangGraph orchestrator. **Phase 2 only** - not active in MVP1 except through the K8s HTTP agent path below.

**Request Body:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "suggested_actions": [
    {
      "action_id": "act-001",
      "action_type": "recycle_pod",
      "target_resource": "payment-service",
      "target_namespace": "production",
      "parameters": {},
      "priority": 1
    }
  ],
  "human_loop_enabled": true,
  "approver_group": "sre-team",
  "agent_config": "agents/k8s_recycler.md"
}
```

**Response `202 Accepted`:**
```json
{
  "orchestrator_run_id": "run-20260521-abc",
  "incident_id": "ims-20260521-a3f9c",
  "status": "pending_approval",
  "notification_sent_to": ["sre-lead@company.com"],
  "approval_expires_at": "2026-05-21T09:42:00Z",
  "message": "Approval request sent. Orchestrator paused at approval gate."
}
```

---

#### POST `/api/v1/agents/http`

MVP1 Kubernetes HTTP action agent. Executes the approved remediation action directly via the Kubernetes API after human approval. Runs the LangGraph k8s_recycler agent.

**Request Body:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "action_id": "act-001",
  "action_type": "recycle_pod",
  "target_namespace": "production",
  "target_resource": "payment-service",
  "parameters": {},
  "approved_by": "sre-lead@company.com",
  "approval_timestamp": "2026-05-21T09:15:00Z",
  "agent_config": "agents/k8s_recycler.md"
}
```

**Response `200 OK`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "action_id": "act-001",
  "action_type": "recycle_pod",
  "status": "executed",
  "result": "success",
  "detail": "3 pods deleted in production/payment-service. Kubernetes rescheduled all within 45 seconds.",
  "health_status": "healthy",
  "executed_at": "2026-05-21T09:15:45Z",
  "health_checked_at": "2026-05-21T09:16:20Z"
}
```

**Response `403 Forbidden`:**
```json
{
  "error": "namespace_denied",
  "message": "Namespace 'kube-system' is not permitted by k8s_recycler.md config",
  "allowed_namespaces": ["production", "staging"]
}
```

**Response `400 Bad Request` (no approval):**
```json
{
  "error": "approval_required",
  "message": "Action cannot be executed without explicit human approval. approval_timestamp is required."
}
```

---

### 7.10 Notification APIs

#### POST `/api/v1/incidents/notifications`

Create a new notification (approval request, alert, status update).

**Request Body:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "type": "approval_required",
  "channel": "slack",
  "priority": "high",
  "message": "P1 Incident requires approval: recycle_pod on payment-service in production",
  "action_payload": {
    "action_id": "act-001",
    "action_type": "recycle_pod",
    "target_resource": "payment-service",
    "target_namespace": "production"
  },
  "recipients": ["sre-lead@company.com"],
  "expires_in_minutes": 30
}
```

**Response `201 Created`:**
```json
{
  "notification_id": "notif-20260521-00123",
  "incident_id": "ims-20260521-a3f9c",
  "status": "sent",
  "channel": "slack",
  "expires_at": "2026-05-21T09:42:00Z",
  "created_at": "2026-05-21T09:12:00Z"
}
```

---

#### PUT `/api/v1/incidents/notifications/{notification_id}`

Acknowledge, action, escalate, or close a notification.

**Path Parameter:** `notification_id`

**Request Body:**
```json
{
  "action": "approved",
  "acknowledged_by": "sre-lead@company.com",
  "comment": "Approving pod recycle - confirmed safe to execute",
  "action_taken": "approved"
}
```

**Response `200 OK`:**
```json
{
  "notification_id": "notif-20260521-00123",
  "status": "actioned",
  "action_taken": "approved",
  "acknowledged_by": "sre-lead@company.com",
  "acknowledged_at": "2026-05-21T09:15:00Z"
}
```

---

#### GET `/api/v1/incidents/notifications/{notification_id}`

Retrieve full notification detail including acknowledgement history.

**Response `200 OK`:**
```json
{
  "notification_id": "notif-20260521-00123",
  "incident_id": "ims-20260521-a3f9c",
  "type": "approval_required",
  "channel": "slack",
  "priority": "high",
  "status": "actioned",
  "message": "P1 Incident requires approval: recycle_pod on payment-service",
  "action_payload": {
    "action_id": "act-001",
    "action_type": "recycle_pod",
    "target_resource": "payment-service"
  },
  "recipients": ["sre-lead@company.com"],
  "acknowledged_by": "sre-lead@company.com",
  "acknowledged_at": "2026-05-21T09:15:00Z",
  "action_taken": "approved",
  "expires_at": "2026-05-21T09:42:00Z",
  "created_at": "2026-05-21T09:12:00Z"
}
```

---

### 7.11 Source Write-Back API

#### POST `/api/v1/incidents/{incident_id}/sync`

Write the resolution outcome back to the originating source system (ServiceNow or Jira). Called automatically at Step 12 of the workflow after incident reaches `resolved` or `manual_handling` state.

**Path Parameter:** `incident_id`

**Request Body:** _(optional override)_
```json
{
  "force": false,
  "override_status": null,
  "override_notes": null
}
```

**Response `200 OK`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "source_system": "servicenow",
  "external_id": "INC0012345",
  "sync_status": "success",
  "source_updated_to": "resolved",
  "synced_at": "2026-05-21T09:16:15Z"
}
```

**Response `404 Not Found`:**
```json
{
  "error": "not_found",
  "message": "Incident ims-20260521-xxxxx not found"
}
```

**Response `502 Bad Gateway`:**
```json
{
  "error": "source_system_unreachable",
  "source_system": "servicenow",
  "message": "ServiceNow API returned 503. Sync queued for retry.",
  "retry_scheduled_at": "2026-05-21T09:21:00Z"
}
```

---
## 8. Non-Functional Requirements

### 8.1 NFR Table

| Category | Requirement | Target |
|---|---|---|
| Availability | System uptime | 99.5% |
| Latency | Full analyze endpoint (p95) | < 3s (embed API + Weaviate + Grok combined) |
| Latency | KB search alone (p95) | < 300ms |
| Latency | Bulk ingestion (50 records) | < 10s |
| Throughput | Kafka consumer horizontal scaling | Configurable replica count |
| Embedding | OCI Gen AI shared - zero dedicated hosting | No VM/GPU for embedding |
| Abstraction | All services behind interfaces | Plug-and-play swap of any component |
| Configurability | All agents via MD files | Behavior change without code change |
| Security | API authentication | JWT / API key on all endpoints |
| Audit | All state changes logged | Full immutable audit trail in MongoDB |
| Hosting | Cloud | Oracle Cloud Infrastructure (OCI) |

### 8.2 Feature Flags (UI Configurable)

All flags stored in MongoDB `system_config` collection. Editable from the Configuration panel in the dashboard. Changes take effect immediately without redeployment.

| Flag | Default | Description |
|---|---|---|
| `human_loop_enabled` | `true` | Require approval before any action. MVP1: always true. |
| `auto_heal_enabled` | `false` | Enable full auto-healer. Phase 2 only. |
| `primary_llm_enabled` | `true` | Use primary Grok endpoint |
| `fallback_to_secondary` | `true` | Fall back to secondary on primary failure |
| `kb_similarity_threshold` | `0.75` | Known vs Unknown routing cutoff |
| `kb_search_top_k` | `5` | Number of KB results per search |
| `bulk_max_records` | `50` | Max records per bulk ingestion |
| `approval_timeout_minutes` | `30` | Auto-expire unanswered approvals |
| `notification_channels` | `["slack","email"]` | Active channels |
| `rai_min_confidence` | `0.50` | Minimum confidence before guardrail warning |

---

## 9. End-to-End Workflow

### 9.1 MVP1 Happy Path

```
Step 01: Incident Pushed
         POST /api/v1/incidents/analyze  (facade - synchronous)
         OR   POST /api/v1/incidents     (async via Kafka)
              |
              v
Step 02: Normalize via Source Adapter
         ITicketingSystem.normalize(raw_payload) -> NormalizedIncident
         ServiceNow, Jira, PagerDuty, or custom
              |
              v
Step 03: Store Raw Incident
         POST /api/v1/store -> MongoDB (status: "received")
         Original JSON payload stored as-is + IMS metadata
              |
              | [Kafka: incidents.new  OR  synchronous in facade]
              v
Step 04: Generate Embedding (OCI Gen AI API call)
         POST /api/v1/embeddings/{incident_id}
         OCIGenAIEmbedding.embed(build_embedding_text(incident))
         Input type: SEARCH_DOCUMENT
         Returns 1024-dimensional Cohere vector
              |
              v
Step 05: Search Knowledge Base
         POST /api/v1/kb/entries/search
         Weaviate hybrid search (vector + BM25, alpha=0.75)
         Returns top-5 results with similarity scores
              |
              v
Step 06: Route by Similarity Score
         +--------------------------------------------------+
         |  top_score >= 0.75  ->  KNOWN ISSUE HANDLER      |
         |  top_score <  0.75  ->  UNKNOWN ISSUE HANDLER    |
         +--------------------------------------------------+
         Log routing decision + score to audit trail
              |
         +----+--------------------------------------------+
         |                                                 |
    [KNOWN ISSUE - no LLM]                    [UNKNOWN ISSUE - LLM]
         |                                                 |
         v                                                 v
Step 06a: Retrieve Historical Resolution       Step 06b: LangChain RAG Chain
          Directly from top KB result                    Context Builder:
          Skip LLM (fast, low cost)                      incident + top-5 citations
          Format resolution steps                        POST /api/v1/analyzer/primary
          for engineer review                            Grok LLM -> JSON response
                                                         Min 3 ranked recommendations
              |                                                 |
              +---------------------------+-------------------+-+
                                          |
                                          v
Step 07: RAI Guardrails Check
         BasicRAIGuardrails.validate()
         - confidence_score >= 0.50
         - at least 1 recommendation present
         - auto_exec_permitted = false enforced on every action
              |
              v
Step 08: Store Analysis Results
         PUT  /api/v1/store/{incident_id}  (MongoDB - analysis fields)
         POST /api/v1/kb/entries           (Weaviate - new KB entry)
              |
              v
Step 09: Return Recommendations to API Caller / Dashboard
         API Response: recommendations + confidence + citations + routing_decision
         Dashboard Incident Board and Analysis View updated
              |
              v
Step 10: Human Review in Dashboard
         Engineer sees recommendations in Approval Queue
         +--------------------------------------------------+
         | Accept -> proceed to Step 11                     |
         | Reject -> MANUAL_HANDLING (terminal, no AI loop) |
         +--------------------------------------------------+
              |  [Accepted]
              v
Step 11: K8s Pod Recycle - MVP1 only - one scenario only
         POST /api/v1/agents/http
         LangGraph k8s_recycler agent executes:
           1. KubernetesConnector.recycle_pod("production", "service2")
           2. Wait health_check_wait_seconds (30s)
           3. KubernetesConnector.check_health("service2")
           4. If degraded: retry once
           5. If still degraded: escalate
              |
              v
Step 12: Update Records
         PUT  /api/v1/store/{incident_id}       (status: resolved)
         PUT  /api/v1/kb/entries/{kb_id}        (KB updated with outcome)
         POST /api/v1/incidents/{id}/sync       (write-back to source system)
              |
              v
Step 13: Notifications + Dashboard
         POST /api/v1/incidents/notifications   (incident_resolved)
         Dashboard reflects full lifecycle
         Audit trail complete and immutable
```

### 9.2 Manual Handling Path (Terminal - No Return to Loop)

```
Engineer rejects ALL recommendations in dashboard
         |
         v
Incident status -> "manual_handling"

Audit trail entry added:
{
  "action": "rejected_to_manual",
  "performed_by": "engineer@company.com",
  "details": "AI recommendation rejected. AI loop disabled for this ticket."
}
         |
         v
Engineer resolves manually outside IMS
Engineer marks complete in dashboard: PUT /api/v1/incidents/{id}
         |
         v
Incident status -> "resolved" (manual)
         |
         v
Engineer submits feedback form in dashboard
         |
         v
KB updated with manual_resolution: true
(future similar incidents may be flagged as "previously manual handled")
         |
         v
POST /api/v1/incidents/{id}/sync -> write-back to source system
```

### 9.3 Kafka Topic Map

| Topic | Producer | Consumer | Payload Summary |
|---|---|---|---|
| `incidents.raw` | Ingestion Service | Storage Service | Full raw incident payload |
| `incidents.new` | Ingestion Service | Embedding Service | incident_id + metadata |
| `embeddings.ready` | Embedding Service | Vector DB Service | incident_id + vector (1024-dim) |
| `kb.searched` | Vector DB Service | Routing Engine | incident + KB results + top_score |
| `analysis.complete` | Handler (Known/Unknown) | Storage + K8s Agent | analysis + actions |
| `approval.requested` | K8s Agent | Notification Service | action payload + approver group |
| `approval.granted` | Notification Service | K8s Agent | approval + approver + timestamp |
| `action.complete` | K8s Agent | Storage + Vector DB | action result + health status |
| `notifications.dispatch` | Notification Service | Dashboard / Slack / Email | notification payload |

---

## 10. Database Design - MongoDB

### 10.1 Collections Overview

```mermaid
erDiagram
    incidents {
        ObjectId _id
        string incident_id
        string external_id
        string source_system
        string title
        string severity
        string category
        string status
        string routing_decision
        float top_kb_similarity
        string handler_used
        bool manual_handling
        object metadata
        array logs
        array tags
        object analysis
        array auto_heal_actions
        array audit_trail
        datetime created_at
        datetime updated_at
    }
    notifications {
        ObjectId _id
        string notification_id
        string incident_id
        string type
        string channel
        string status
        object action_payload
        string acknowledged_by
        datetime expires_at
        datetime created_at
    }
    system_config {
        ObjectId _id
        string key
        string value
        string value_type
        string description
        string updated_by
        datetime updated_at
    }
    audit_log {
        ObjectId _id
        string incident_id
        string action
        string performed_by
        object before_state
        object after_state
        datetime timestamp
    }
    kb_references {
        ObjectId _id
        string incident_id
        string kb_id
        float similarity_score
        datetime searched_at
    }
    incidents ||--o{ notifications : "triggers"
    incidents ||--o{ audit_log : "logged in"
    incidents ||--o{ kb_references : "matched against"
```

### 10.2 `incidents` Collection - Full Document Schema

```json
{
  "_id": "ObjectId",
  "incident_id": "ims-20260521-a3f9c",
  "external_id": "INC0012345",
  "source_system": "servicenow",
  "batch_id": "batch-20260521-001",

  "title": "Database connection pool exhausted in payment-service",
  "description": "Production payment service is failing with JDBC connection timeout errors...",
  "severity": "P1",
  "priority": "high",
  "category": "infrastructure",
  "sub_category": "database",
  "environment": "production",
  "status": "resolved",

  "routing_decision": "known_issue",
  "top_kb_similarity": 0.91,
  "handler_used": "known_issue_handler",
  "manual_handling": false,

  "affected_services": ["payment-service", "order-service"],
  "affected_region": "ap-mumbai-1",
  "assignee": "sre-team",
  "reported_by": "monitoring-system",

  "tags": ["database", "connection-pool", "p1"],

  "metadata": {
    "source_url": "https://company.servicenow.com/incident.do?sys_id=abc123",
    "source_created_at": "2026-05-21T09:00:00Z",
    "source_updated_at": "2026-05-21T09:05:00Z",
    "custom_fields": {}
  },

  "logs": [
    {
      "log_id": "log-001",
      "timestamp": "2026-05-21T08:59:45Z",
      "level": "ERROR",
      "source": "payment-service",
      "message": "HikariPool-1 - Connection is not available, request timed out after 30000ms",
      "host": "payment-pod-7d9f4-abc",
      "trace_id": "abc123xyz",
      "span_id": "span-001",
      "structured_data": {}
    },
    {
      "log_id": "log-002",
      "timestamp": "2026-05-21T08:59:50Z",
      "level": "FATAL",
      "source": "payment-service",
      "message": "Unable to acquire connection from pool after 30000ms",
      "host": "payment-pod-7d9f4-xyz",
      "trace_id": "abc124xyz"
    }
  ],

  "analysis": {
    "model_used": "grok-2-latest",
    "provider": "grok",
    "prompt_template": "incident_analysis_v2",
    "root_cause": "Connection pool size (10) insufficient for current traffic spike (3x normal load)",
    "impact_assessment": "Payment processing degraded for ~2000 users in AP region. Checkout failure rate 94%.",
    "confidence_score": 0.91,
    "suggested_actions": [
      {
        "action_id": "act-001",
        "rank": 1,
        "action_type": "recycle_pod",
        "target_resource": "payment-service",
        "target_namespace": "production",
        "parameters": {},
        "rationale": "Immediate relief from exhausted connections. Historical match INC0009876.",
        "confidence": 0.91,
        "auto_exec_permitted": false
      },
      {
        "action_id": "act-002",
        "rank": 2,
        "action_type": "scale_deployment",
        "target_resource": "payment-service",
        "target_namespace": "production",
        "parameters": {"replicas": 5},
        "rationale": "Handle traffic volume with increased replicas post-recycle",
        "confidence": 0.87,
        "auto_exec_permitted": false
      }
    ],
    "citations": ["kb-uuid-001", "kb-uuid-003"],
    "guardrail_passed": true,
    "guardrail_warnings": [],
    "analyzed_at": "2026-05-21T09:12:30Z"
  },

  "auto_heal_actions": [
    {
      "action_id": "act-001",
      "action_type": "recycle_pod",
      "target_resource": "payment-service",
      "target_namespace": "production",
      "status": "executed",
      "approved_by": "sre-lead@company.com",
      "approved_at": "2026-05-21T09:15:00Z",
      "executed_at": "2026-05-21T09:15:45Z",
      "result": "success",
      "result_detail": "3 pods recycled in production/payment-service. All Running within 45s.",
      "health_status": "healthy",
      "health_checked_at": "2026-05-21T09:16:20Z"
    }
  ],

  "audit_trail": [
    {
      "timestamp": "2026-05-21T09:12:00Z",
      "action": "created",
      "performed_by": "ingestion-service",
      "details": "Incident received via POST /api/v1/incidents/analyze"
    },
    {
      "timestamp": "2026-05-21T09:12:05Z",
      "action": "embedding_generated",
      "performed_by": "embedding-service",
      "details": "Embedding generated. Model: cohere.embed-english-v3.0. Dimensions: 1024."
    },
    {
      "timestamp": "2026-05-21T09:12:07Z",
      "action": "routed",
      "performed_by": "routing-engine",
      "details": "known_issue (score=0.91, threshold=0.75)"
    },
    {
      "timestamp": "2026-05-21T09:12:08Z",
      "action": "analysis_complete",
      "performed_by": "known-issue-handler",
      "details": "Historical resolution retrieved from kb-uuid-001. No LLM call."
    },
    {
      "timestamp": "2026-05-21T09:15:00Z",
      "action": "approved",
      "performed_by": "sre-lead@company.com",
      "details": "Action act-001 (recycle_pod) approved. Comment: Safe to execute."
    },
    {
      "timestamp": "2026-05-21T09:15:45Z",
      "action": "executed",
      "performed_by": "k8s-recycler-agent",
      "details": "Pod recycle completed. Health: healthy."
    },
    {
      "timestamp": "2026-05-21T09:16:15Z",
      "action": "synced_to_source",
      "performed_by": "sync-service",
      "details": "ServiceNow INC0012345 updated to resolved."
    }
  ],

  "resolution_notes": "Connection pool exhaustion resolved via pod recycle. Service healthy within 60 seconds.",
  "resolved_at": "2026-05-21T09:16:00Z",
  "kb_entry_id": "kb-uuid-009",
  "embedding_id": "embed-20260521-001",
  "created_at": "2026-05-21T09:12:00Z",
  "updated_at": "2026-05-21T09:16:30Z"
}
```

### 10.3 Incident Status Enum

| Status | Description |
|---|---|
| `received` | Stored, pipeline not yet started |
| `in_progress` | Processing pipeline running |
| `analyzing` | Embedding / KB search / LLM executing |
| `pending_approval` | Recommendations ready, awaiting human |
| `healing` | K8s agent executing approved action |
| `resolved` | Closed via AI-assisted path |
| `manual_handling` | Human rejected AI; resolving manually (terminal) |
| `closed` | Final closed state (either path) |

### 10.4 MongoDB Indexes

```javascript
// incidents collection
db.incidents.createIndex({ "incident_id": 1 }, { unique: true })
db.incidents.createIndex({ "external_id": 1, "source_system": 1 })
db.incidents.createIndex({ "status": 1, "severity": 1 })
db.incidents.createIndex({ "routing_decision": 1, "created_at": -1 })
db.incidents.createIndex({ "created_at": -1 })
db.incidents.createIndex({ "affected_services": 1 })
db.incidents.createIndex({ "batch_id": 1 })

// notifications collection
db.notifications.createIndex({ "notification_id": 1 }, { unique: true })
db.notifications.createIndex({ "incident_id": 1 })
db.notifications.createIndex({ "status": 1, "expires_at": 1 })

// system_config collection
db.system_config.createIndex({ "key": 1 }, { unique: true })

// audit_log collection
db.audit_log.createIndex({ "incident_id": 1, "timestamp": -1 })
```

---
## 11. Database Design - Weaviate Vector DB

### 11.1 Schema Design Principles

- **Single class, company-wide:** All incidents from all source systems stored in one `IncidentKB` class. No split per source system or per category.
- **Existing OCI instance:** Weaviate instance already provisioned. MVP1 requires schema configuration only - no new provisioning.
- **Hybrid search:** BM25 keyword + vector similarity for optimal retrieval.
- **1024 dimensions:** Matches OCI Gen AI Cohere Embed v3 output exactly.

### 11.2 Weaviate Class Definition

```json
{
  "class": "IncidentKB",
  "description": "Company-wide incident knowledge base for RAG-based resolution",
  "vectorizer": "none",
  "vectorIndexType": "hnsw",
  "vectorIndexConfig": {
    "distance": "cosine",
    "ef": 128,
    "efConstruction": 200,
    "maxConnections": 64
  },
  "properties": [
    { "name": "incidentId",        "dataType": ["text"],    "indexFilterable": true,  "indexSearchable": false },
    { "name": "externalId",        "dataType": ["text"],    "indexFilterable": true },
    { "name": "sourceSystem",      "dataType": ["text"],    "indexFilterable": true },
    { "name": "title",             "dataType": ["text"],    "indexSearchable": true },
    { "name": "description",       "dataType": ["text"],    "indexSearchable": true },
    { "name": "severity",          "dataType": ["text"],    "indexFilterable": true },
    { "name": "category",          "dataType": ["text"],    "indexFilterable": true },
    { "name": "affectedServices",  "dataType": ["text[]"],  "indexFilterable": true },
    { "name": "rootCause",         "dataType": ["text"],    "indexSearchable": true },
    { "name": "resolutionSummary", "dataType": ["text"],    "indexSearchable": true },
    { "name": "suggestedActions",  "dataType": ["text"] },
    { "name": "appliedActions",    "dataType": ["text"] },
    { "name": "handlerUsed",       "dataType": ["text"],    "indexFilterable": true },
    { "name": "manualResolution",  "dataType": ["boolean"], "indexFilterable": true },
    { "name": "tags",              "dataType": ["text[]"],  "indexFilterable": true },
    { "name": "embeddingText",     "dataType": ["text"] },
    { "name": "embeddingModel",    "dataType": ["text"] },
    { "name": "confidenceScore",   "dataType": ["number"] },
    { "name": "resolvedAt",        "dataType": ["date"],    "indexFilterable": true },
    { "name": "createdAt",         "dataType": ["date"],    "indexFilterable": true }
  ]
}
```

`_vector` is the implicit 1024-dimensional float vector field (Cohere Embed v3). It is not listed in properties but is required in all write operations.

### 11.3 Weaviate ER Representation

```
+-------------------------------------------------------------+
|               Weaviate Class: IncidentKB                    |
|               (Company Namespace - Single Class)            |
+-------------------------------------------------------------+
|  uuid              TEXT    PK  (Weaviate auto-generated)   |
|  incidentId        TEXT  [IDX] IMS internal incident ID    |
|  externalId        TEXT  [IDX] Source system ticket ID     |
|  sourceSystem      TEXT  [IDX] servicenow | jira | custom  |
|  title             TEXT  [SRC] BM25 searchable             |
|  description       TEXT  [SRC] BM25 searchable             |
|  severity          TEXT  [IDX] Filterable: P1-P4           |
|  category          TEXT  [IDX] Filterable                  |
|  affectedServices  TEXT[]][IDX] Filterable                 |
|  rootCause         TEXT  [SRC] BM25 searchable             |
|  resolutionSummary TEXT  [SRC] BM25 searchable             |
|  suggestedActions  TEXT        JSON-serialised array       |
|  appliedActions    TEXT        JSON-serialised array       |
|  handlerUsed       TEXT  [IDX] known_issue|unknown_issue   |
|  manualResolution  BOOL  [IDX] Filterable                  |
|  tags              TEXT[]][IDX] Filterable                 |
|  embeddingText     TEXT        Source text for audit       |
|  embeddingModel    TEXT        cohere.embed-english-v3.0   |
|  confidenceScore   NUM         0.0 - 1.0                   |
|  resolvedAt        DATE  [IDX] Filterable                  |
|  createdAt         DATE  [IDX] Filterable                  |
|  _vector           FLOAT[1024] OCI Gen AI Cohere Embed v3  |
+-------------------------------------------------------------+
```

### 11.4 Weaviate Setup - Existing Instance (MVP1)

```python
import weaviate

client = weaviate.Client(
    url=WEAVIATE_URL,
    auth_client_secret=weaviate.AuthApiKey(api_key=WEAVIATE_API_KEY))

def configure_existing_weaviate(client):
    """
    MVP1: Weaviate instance already exists on OCI.
    Configure schema only - no provisioning required.
    """
    # Step 1: Connectivity check
    assert client.is_ready(), "Weaviate not reachable - check OCI network/security list"

    # Step 2: Create class if not present
    if not client.schema.exists("IncidentKB"):
        client.schema.create_class(INCIDENT_KB_SCHEMA)
        print("IncidentKB class created on existing Weaviate instance")
    else:
        print("IncidentKB already exists - validating schema...")
        existing = client.schema.get("IncidentKB")
        check_schema_compatibility(existing, INCIDENT_KB_SCHEMA)

    # Step 3: Verify entry count
    result = client.query.aggregate("IncidentKB").with_meta_count().do()
    count  = result["data"]["Aggregate"]["IncidentKB"][0]["meta"]["count"]
    print(f"Existing KB entry count: {count}")
    if count == 0:
        print("WARNING: KB is empty. Run POST /api/v1/kb/index/bulk to seed with historical data.")
    print("Weaviate ready for IMS use")
```

### 11.5 Weaviate Setup - New Environment (Non-MVP1)

```yaml
# docker-compose.yml - for new environment provisioning only
version: '3.4'
services:
  weaviate:
    image: semitechnologies/weaviate:1.24.1
    ports:
      - "8080:8080"
    environment:
      QUERY_DEFAULTS_LIMIT: 25
      AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED: 'false'
      AUTHENTICATION_APIKEY_ENABLED: 'true'
      AUTHENTICATION_APIKEY_ALLOWED_KEYS: '${WEAVIATE_API_KEY}'
      PERSISTENCE_DATA_PATH: '/var/lib/weaviate'
      DEFAULT_VECTORIZER_MODULE: 'none'
      CLUSTER_HOSTNAME: 'ims-weaviate-node1'
    volumes:
      - weaviate_data:/var/lib/weaviate
volumes:
  weaviate_data:
```

---

## 12. JSON Schema Reference

### 12.1 Universal Incident Schema - Source-Agnostic

This schema defines the canonical normalised form. Source-specific adapters (ServiceNow, Jira, etc.) transform their native payloads into this schema before hitting the ingestion API.

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "$id": "https://ims.company.com/schemas/incident/v1",
  "title": "IMS Incident - Universal Schema",
  "type": "object",
  "required": ["source_system", "external_id", "title", "severity"],
  "properties": {
    "source_system": {
      "type": "string",
      "enum": ["servicenow", "jira", "pagerduty", "opsgenie", "custom"],
      "description": "Origin system identifier"
    },
    "external_id": {
      "type": "string",
      "description": "Native ticket or incident ID from the source system"
    },
    "title": {
      "type": "string",
      "maxLength": 500
    },
    "description": {
      "type": "string"
    },
    "severity": {
      "type": "string",
      "enum": ["P1", "P2", "P3", "P4", "critical", "high", "medium", "low"],
      "description": "Normalised severity level"
    },
    "priority": {
      "type": "string",
      "enum": ["urgent", "high", "medium", "low"]
    },
    "category": {
      "type": "string",
      "enum": ["infrastructure", "application", "security", "network", "database", "other"]
    },
    "sub_category": { "type": "string" },
    "environment": {
      "type": "string",
      "enum": ["production", "staging", "development", "dr"]
    },
    "affected_services": {
      "type": "array",
      "items": { "type": "string" }
    },
    "affected_region": { "type": "string" },
    "assignee": { "type": "string" },
    "reported_by": { "type": "string" },
    "tags": {
      "type": "array",
      "items": { "type": "string" }
    },
    "metadata": {
      "type": "object",
      "properties": {
        "source_url":        { "type": "string", "format": "uri" },
        "source_created_at": { "type": "string", "format": "date-time" },
        "source_updated_at": { "type": "string", "format": "date-time" },
        "custom_fields":     { "type": "object" }
      }
    },
    "logs": {
      "type": "array",
      "description": "Log entries attached to this incident",
      "items": {
        "type": "object",
        "required": ["timestamp", "level", "message"],
        "properties": {
          "log_id":          { "type": "string" },
          "timestamp":       { "type": "string", "format": "date-time" },
          "level": {
            "type": "string",
            "enum": ["TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL"]
          },
          "source":          { "type": "string" },
          "message":         { "type": "string" },
          "host":            { "type": "string" },
          "trace_id":        { "type": "string" },
          "span_id":         { "type": "string" },
          "structured_data": { "type": "object" }
        }
      }
    }
  }
}
```

---

## 13. Embedding Strategy - OCI Gen AI API

### 13.1 Model Selection

| Model | Dimensions | Hosting | Cost | Latency | Decision |
|---|---|---|---|---|---|
| **OCI Gen AI Cohere Embed v3** | **1024** | **None (shared API)** | **Zero** | ~200ms | **Selected** |
| all-MiniLM-L6-v2 (self-hosted) | 384 | VM required | VM cost | ~5ms | Not selected |
| OpenAI text-embedding-3-small | 1536 | None (API) | Per-call | ~100ms | Not selected |
| Cohere Embed API (direct) | 1024 | None (API) | Per-call | ~100ms | Phase 2 fallback |

**Decision rationale:** OCI Gen AI shared embeddings provide zero hosting cost, no model maintenance overhead, native OCI service integration (same compartment, same IAM), and higher quality 1024-dimensional vectors. The ~200ms network latency overhead is acceptable within the 3s total analyze endpoint target.

### 13.2 OCI Gen AI Embedding Details

| Property | Value |
|---|---|
| Service | OCI Generative AI - Embed Text |
| Model | `cohere.embed-english-v3.0` |
| Dimensions | 1024 |
| Max input tokens | 512 per input string |
| Max batch size | 96 inputs per API call |
| Input type for indexing | `SEARCH_DOCUMENT` |
| Input type for search | `SEARCH_QUERY` |
| Truncation | `END` |
| Auth | Instance principal (recommended for OCI VMs) or API key |
| Cost | Shared endpoint - no dedicated infrastructure |

### 13.3 Embedding Text Construction

```python
def build_embedding_text(incident: NormalizedIncident) -> str:
    """
    Construct text for SEARCH_DOCUMENT embedding (ingestion/indexing time).
    Targets Cohere Embed v3 - richer text gives better retrieval.
    Capped at ~400 tokens to stay within 512-token OCI limit.
    """
    parts = [
        f"Title: {incident.title}",
        f"Category: {incident.category}",
        f"Severity: {incident.severity}",
        f"Environment: {incident.environment}",
        f"Description: {incident.description[:400]}",
    ]
    if incident.affected_services:
        parts.append("Affected services: " + ", ".join(incident.affected_services))
    # Top 3 ERROR/FATAL log messages only
    error_logs = [log.message for log in incident.logs
                  if log.level in ("ERROR", "FATAL")][:3]
    if error_logs:
        parts.append("Error messages: " + " | ".join(error_logs))
    if incident.tags:
        parts.append("Tags: " + ", ".join(incident.tags))
    return "\n".join(parts)


def build_search_query_text(incident: NormalizedIncident) -> str:
    """
    Shorter text for SEARCH_QUERY embedding (search time).
    Different input_type produces different vector - do not mix with SEARCH_DOCUMENT.
    """
    return f"{incident.title}. {incident.description[:200]}"
```

### 13.4 Embedding Pipeline

```python
async def run_embedding_pipeline(incident_id: str) -> dict:
    """
    Full pipeline:
    1. Fetch incident from MongoDB
    2. Build embedding text
    3. Call OCI Gen AI API via IEmbeddingProvider
    4. Return vector + metadata (caller stores to Weaviate)
    """
    incident       = await mongo_client.get_incident(incident_id)
    embedding_text = build_embedding_text(incident)
    provider       = ProviderRegistry.get("embedding")   # OCIGenAIEmbedding
    vector         = provider.embed(embedding_text)       # OCI API call

    return {
        "incident_id":    incident_id,
        "model_id":       provider.model_id,
        "dimensions":     provider.dimensions,
        "embedding":      vector,
        "embedding_text": embedding_text,
        "generated_at":   datetime.utcnow().isoformat()
    }
```

---

## 14. Knowledge Base Operations

### 14.1 Hybrid Search - Top-K

```python
def search_kb(incident: NormalizedIncident, top_k: int = 5) -> list:
    """
    Hybrid search: 75% vector similarity + 25% BM25 keyword match.
    Uses SEARCH_QUERY input type for the query vector (different from SEARCH_DOCUMENT).
    Filtered by category and severity for more relevant results.
    """
    provider  = ProviderRegistry.get("embedding")
    vector_db = ProviderRegistry.get("vector_db")

    # Use SEARCH_QUERY type for search - NOT SEARCH_DOCUMENT
    search_vector = provider.embed_for_search(
        build_search_query_text(incident))

    return vector_db.search(
        vector  = search_vector,
        top_k   = top_k,
        filters = {
            "category": incident.category,
            "severity": incident.severity
        }
    )
```

### 14.2 Context Builder

```python
def build_context(incident: NormalizedIncident, kb_results: list) -> dict:
    return {
        "incident": incident,
        "citations": [
            {
                "citation_number": i + 1,
                "kb_id":           r.kb_id,
                "incident_title":  r.title,
                "root_cause":      r.root_cause,
                "resolution":      r.resolution_summary,
                "actions":         r.suggested_actions,
                "similarity":      round(r.similarity_score, 3)
            }
            for i, r in enumerate(kb_results[:5])
        ]
    }
```

### 14.3 KB Update After Resolution

```python
def update_kb_post_resolution(kb_id: str, incident: dict,
                               handler: str, manual: bool = False):
    """
    Called at Step 12 after incident is resolved.
    Updates KB entry with actual applied actions and outcome.
    """
    ProviderRegistry.get("vector_db").update(kb_id, {
        "resolutionSummary": incident.get("resolution_notes", ""),
        "appliedActions":    json.dumps(incident.get("auto_heal_actions", [])),
        "handlerUsed":       handler,
        "manualResolution":  manual,
        "resolvedAt":        incident.get("resolved_at"),
        "confidenceScore":   incident["analysis"].get("confidence_score", 0)
    })
```

### 14.4 Historical Bulk Load Implementation

```python
async def bulk_index_historical(incidents: list, overwrite: bool = False) -> dict:
    """
    Bulk loads historical incidents into Weaviate.
    Batches embedding calls to 96 per OCI API request.
    Reports failures per-record without aborting the batch.
    """
    provider  = ProviderRegistry.get("embedding")
    vector_db = ProviderRegistry.get("vector_db")
    results   = {"indexed": 0, "skipped": 0, "failed": 0, "failures": []}

    # Build embedding texts for all incidents
    embedding_texts = [build_embedding_text(inc) for inc in incidents]

    # Batch embed - OCI Gen AI limit is 96 per call
    all_vectors = provider.embed_batch(embedding_texts)

    for i, (incident, vector) in enumerate(zip(incidents, all_vectors)):
        try:
            # Duplicate check
            if not overwrite:
                existing = check_duplicate(
                    incident.external_id, incident.source_system)
                if existing:
                    results["skipped"] += 1
                    continue

            kb_entry = KBEntry(
                incident_id       = incident.incident_id or f"hist-{generate_id()}",
                title             = incident.title,
                root_cause        = incident.root_cause or "",
                resolution_summary= incident.resolution_summary or "",
                suggested_actions = incident.suggested_actions or [],
                applied_actions   = incident.applied_actions or [],
                tags              = incident.tags,
                severity          = incident.severity,
                category          = incident.category,
                embedding_text    = embedding_texts[i],
                handler_used      = "historical_import",
                manual_resolution = False
            )
            vector_db.store(kb_entry, vector)
            results["indexed"] += 1

        except Exception as e:
            results["failed"] += 1
            results["failures"].append({
                "index":       i,
                "external_id": getattr(incident, "external_id", "unknown"),
                "reason":      str(e)
            })

    return results
```

---

## 15. Known vs Unknown Issue Routing

### 15.1 Routing Logic

```python
def route_incident(kb_results: list, incident: NormalizedIncident) -> dict:
    threshold = float(get_config("kb_similarity_threshold", 0.75))
    top_score = kb_results[0].similarity_score if kb_results else 0.0
    decision  = "known_issue" if top_score >= threshold else "unknown_issue"

    # Log routing decision to audit trail
    append_audit(incident.incident_id, action="routed",
                 detail=f"{decision} (score={top_score:.3f}, threshold={threshold})")

    return {"decision": decision, "top_score": top_score,
            "threshold_used": threshold}
```

### 15.2 Known Issue Handler

```python
def handle_known_issue(incident: NormalizedIncident,
                       top_result: KBResult) -> dict:
    """
    For known issues (KB similarity >= 0.75).
    No LLM call. Historical resolution retrieved directly from KB.
    Human approval always required. auto_exec_permitted always False.
    """
    return {
        "handler":            "known_issue",
        "incident_id":        incident.incident_id,
        "kb_id":              top_result.kb_id,
        "similarity_score":   top_result.similarity_score,
        "source_incident_id": top_result.incident_id,
        "recommendations": [
            {
                "rank":              i + 1,
                "action_type":       act["action_type"],
                "target_resource":   act.get("target_resource"),
                "target_namespace":  act.get("target_namespace"),
                "parameters":        act.get("parameters", {}),
                "rationale":         f"Historical: {top_result.incident_id} "
                                     f"(similarity: {top_result.similarity_score:.2f})",
                "confidence":        top_result.similarity_score,
                "source_kb_id":      top_result.kb_id,
                "auto_exec_permitted": False
            }
            for i, act in enumerate(top_result.suggested_actions)
        ],
        "requires_human_approval": True,
        "auto_exec_permitted":     False
    }
```

### 15.3 Unknown Issue Handler (LangChain RAG Chain)

```python
INCIDENT_ANALYSIS_PROMPT = """
You are an expert Site Reliability Engineer (SRE) and incident response specialist.

## Current Incident
- Incident ID:   {incident_id}
- Title:         {title}
- Severity:      {severity}
- Category:      {category}
- Affected:      {affected}
- Description:   {description}
- Error Logs:    {error_logs}

## Historical Context ({citation_count} partial matches from knowledge base)
{citations}

## Instructions
Return ONLY valid JSON - no preamble, no markdown, no code fences.
{{
  "root_cause": "string",
  "impact_assessment": "string",
  "suggested_actions": [
    {{
      "rank": 1,
      "action_type": "recycle_pod|scale_deployment|restart_service|investigate|other",
      "target_resource": "string",
      "target_namespace": "string",
      "parameters": {{}},
      "rationale": "string",
      "confidence": 0.0
    }}
  ],
  "confidence_score": 0.0,
  "citations_used": ["kb_id"]
}}
Provide MINIMUM 3 suggested_actions ranked by priority.
confidence_score is overall analysis confidence (0.0 to 1.0).
"""

def handle_unknown_issue(incident: NormalizedIncident,
                         kb_results: list) -> dict:
    from langchain.prompts import ChatPromptTemplate
    from langchain_core.output_parsers import JsonOutputParser

    llm    = ProviderRegistry.get("llm_primary")
    prompt = ChatPromptTemplate.from_template(INCIDENT_ANALYSIS_PROMPT)
    chain  = prompt | llm._llm | JsonOutputParser()
    ctx    = build_context(incident, kb_results)

    try:
        result = chain.invoke({
            "incident_id":    incident.incident_id,
            "title":          incident.title,
            "severity":       incident.severity,
            "category":       incident.category,
            "affected":       ", ".join(incident.affected_services),
            "description":    incident.description[:400],
            "error_logs":     format_error_logs(incident.logs),
            "citation_count": len(ctx["citations"]),
            "citations":      format_citations(ctx["citations"])
        })
    except Exception as e:
        # Primary LLM failed - fall back to secondary
        llm2   = ProviderRegistry.get("llm_secondary")
        chain2 = prompt | llm2._llm | JsonOutputParser()
        result = chain2.invoke({ ... })  # same arguments

    # Enforce auto_exec = False on all actions - no exceptions
    for action in result.get("suggested_actions", []):
        action["auto_exec_permitted"] = False

    return {
        "handler":                 "unknown_issue",
        "incident_id":             incident.incident_id,
        "recommendations":         result["suggested_actions"],
        "confidence_score":        result["confidence_score"],
        "citations_used":          result["citations_used"],
        "requires_human_approval": True,
        "auto_exec_permitted":     False
    }
```

---

## 16. LLM Inference Pipeline

### 16.1 Provider Configuration - Grok (MVP1)

```env
# Grok - MVP1 primary and secondary
GROK_BASE_URL=https://api.x.ai/v1
GROK_API_KEY=<secret>
GROK_MODEL=grok-2-latest
GROK_FALLBACK_MODEL=grok-1

# To swap to OCI Gen AI LLM (change registry bootstrap - one line):
# Register OCIGenAILLM(model="cohere.command-r-plus") as "llm_primary"

# To swap to Azure OpenAI (change registry bootstrap - one line):
# Register AzureOpenAILLM(deployment="gpt-4o") as "llm_primary"
```

### 16.2 Fallback Logic

```python
async def invoke_inference(context: dict) -> dict:
    """
    Try primary LLM. On failure, fall back to secondary if enabled.
    Called only by unknown_issue_handler (known_issue skips LLM).
    """
    primary_ok  = get_config("primary_llm_enabled",   True)
    fallback_ok = get_config("fallback_to_secondary", True)

    if primary_ok:
        try:
            return await _call_llm("llm_primary", context)
        except LLMProviderError as e:
            logger.warning(f"Primary LLM failed: {e}")
            if fallback_ok:
                return await _call_llm("llm_secondary", context)
            raise
    elif fallback_ok:
        return await _call_llm("llm_secondary", context)
    else:
        raise RuntimeError("All LLM endpoints disabled in system_config")
```

### 16.3 Response Parser

```python
import json, re

def parse_llm_response(raw: str) -> dict:
    """
    Strip markdown code fences if present, then JSON decode.
    LLM is instructed to return bare JSON but may add fences.
    """
    cleaned = raw.strip()
    cleaned = re.sub(r"^```json\s*|\s*```$", "", cleaned,
                     flags=re.MULTILINE).strip()
    try:
        return json.loads(cleaned)
    except json.JSONDecodeError as e:
        raise ValueError(
            f"LLM returned non-JSON response: {e}. Raw preview: {raw[:300]}")
```

---

## 17. Basic RAI Guardrails

MVP1 guardrails are intentionally minimal. A full guardrail module (PII filtering, content moderation, prompt injection detection, bias detection) is deferred to post-MVP1.

```python
class BasicRAIGuardrails:
    """
    MVP1: three rules only.
    Post-MVP1 extensions: PII detection, output toxicity check,
    prompt injection detection, hallucination scoring.
    """
    MIN_CONFIDENCE = float(get_config("rai_min_confidence", 0.50))

    @classmethod
    def validate(cls, response: dict, incident: NormalizedIncident) -> dict:
        warnings = []

        # Rule 1: Confidence threshold
        score = response.get("confidence_score", 0)
        if score < cls.MIN_CONFIDENCE:
            warnings.append(
                f"Low confidence ({score:.2f} < {cls.MIN_CONFIDENCE}). "
                "Manual review recommended.")

        # Rule 2: At least one recommendation must be present
        if not response.get("recommendations"):
            warnings.append(
                "No recommendations returned. Routing to manual handling.")

        # Rule 3: auto_exec_permitted is always False in MVP1 - enforced here
        for action in response.get("recommendations", []):
            if action.get("auto_exec_permitted") is True:
                action["auto_exec_permitted"] = False
                warnings.append(
                    "auto_exec_permitted overridden to False by RAI guardrails.")

        response["guardrail_warnings"] = warnings
        response["guardrail_passed"]   = (len(warnings) == 0)
        return response
```

---
## 18. Auto-Healer - MVP1 Scope vs Phase 2

### 18.1 MVP1 Scope - K8s Pod Recycle Only (One Scenario)

The only automated action in MVP1 is Kubernetes pod recycle for this exact scenario:

```
SCENARIO: service1 calls service2. service2 is DOWN (broken-pipe / 503).

Step 1: IMS detects K8s pod failure via incident ingestion
Step 2: Known or Unknown handler recommends recycle_pod (target: service2)
Step 3: Engineer reviews recommendation in Dashboard Approval Queue
Step 4: Engineer approves via UI (PUT /api/v1/incidents/notifications/{id})
Step 5: POST /api/v1/agents/http triggers k8s_recycler LangGraph agent
Step 6: KubernetesConnector.recycle_pod("production", "service2")
Step 7: Wait 30 seconds (health_check_wait_seconds in k8s_recycler.md)
Step 8: KubernetesConnector.check_health("service2") - verify pods Running
Step 9: If degraded: retry once (max_retries: 1 in k8s_recycler.md)
Step 10: If still degraded: escalate - notify on-call
Step 11: MongoDB incident updated (status: resolved)
Step 12: Weaviate KB updated with outcome
Step 13: Source system write-back via /sync
```

### 18.2 MVP1 K8s Agent Supported Action Types

| action_type | Description | Kubernetes API Call |
|---|---|---|
| `recycle_pod` | Delete pod, Kubernetes reschedules | DELETE /api/v1/namespaces/{ns}/pods/{name} |
| `scale_deployment` | Increase or decrease replica count | PATCH /apis/apps/v1/namespaces/{ns}/deployments/{name}/scale |
| `restart_deployment` | Rolling restart of all pods | PATCH rollout restart annotation |
| `get_pod_status` | Read pod phase and conditions | GET /api/v1/namespaces/{ns}/pods |

### 18.3 Phase 2 - Full LangGraph Orchestrator

The full auto-healer extends MVP1 with:

| Capability | MVP1 | Phase 2 |
|---|---|---|
| Action types | Pod recycle only | recycle, scale, restart, configmap update, custom HTTP |
| Orchestration | Direct call post-approval | LangGraph multi-node state machine |
| Human loop | Always required | Configurable via `auto_heal_enabled` flag |
| Action source | One hardcoded scenario | Any LLM-suggested action |
| Rollback | None | Automated compensation on failure |
| Multi-service | No | Yes - orchestrate across multiple K8s resources |
| External runbooks | No | Ansible, Terraform, custom scripts via IActionConnector |
| State persistence | MemorySaver (in-process) | MongoDB-backed checkpointer |

**Phase 2 LangGraph state machine:**
```
START
  |
  +-- [human_loop=true]  --> request_approval --> [approved] --> execute
  |                                           --> [rejected] --> manual_handling --> END
  |
  +-- [human_loop=false] --> execute directly
  |
  execute:
    action_1 --> verify_1 --> [success] --> action_2 (if multi-step)
                           --> [failure] --> rollback_1 --> escalate --> END
    final_verify --> update_all_records --> notify --> END
```

**Phase 2 activation:**
- Set `auto_heal_enabled = true` in system_config (UI Configuration panel)
- Set `human_loop_enabled = false` for fully automated (use with caution)
- Requires: `POST /api/v1/agents/orchestrator/incidents` endpoint fully active

---

## 19. Source System Write-Back

After an incident reaches `resolved` or `manual_handling` status, IMS writes the outcome back to the originating ticketing system.

### 19.1 Write-Back Flow

```python
async def sync_to_source(incident_id: str,
                          override_status: str = None,
                          override_notes: str  = None):
    incident = await get_incident(incident_id)
    source   = incident["source_system"]
    adapter  = ProviderRegistry.get(f"source_{source}")

    status = override_status or incident["status"]
    notes  = override_notes  or incident.get("resolution_notes", "")

    success = adapter.write_back(
        incident_id      = incident_id,
        status           = status,
        resolution_notes = notes)

    append_audit(incident_id, "synced_to_source",
                 f"Write-back to {source}: {'success' if success else 'failed'}")

    if not success:
        # Queue for retry
        schedule_sync_retry(incident_id, retry_after_minutes=5)
```

### 19.2 Status Mapping

| IMS Status | ServiceNow State | Jira Status |
|---|---|---|
| `resolved` | `Resolved (6)` | `Done` |
| `manual_handling` | `Resolved (6)` + note: "Manual resolution" | `Done` |
| `closed` | `Closed (7)` | `Closed` |

---

## 20. Notification System

### 20.1 Notification Types

| Type | Trigger | Channel | Audience |
|---|---|---|---|
| `incident_received` | New incident ingested | Dashboard | SRE Team |
| `analysis_complete` | Recommendations ready | Dashboard + Slack | SRE Team |
| `approval_required` | Action awaiting approval | Dashboard + Email + Slack | Approver Group |
| `action_approved` | Engineer approved | Dashboard | SRE Team |
| `action_rejected` | Engineer rejected - manual | Dashboard | SRE Team |
| `action_executed` | K8s action completed | Dashboard + Slack | SRE Team |
| `incident_resolved` | Incident closed | Dashboard + Email | Stakeholders |
| `escalation` | Approval timeout or agent failure | Email + PagerDuty | On-Call |

### 20.2 Notification Document Schema (MongoDB)

```json
{
  "notification_id": "notif-20260521-00123",
  "incident_id":     "ims-20260521-a3f9c",
  "type":            "approval_required",
  "channel":         "slack",
  "priority":        "high",
  "status":          "sent | delivered | acknowledged | actioned | expired",
  "message":         "P1 Incident: recycle_pod on payment-service requires your approval",
  "action_payload": {
    "action_id":       "act-001",
    "action_type":     "recycle_pod",
    "target_resource": "payment-service",
    "target_namespace":"production"
  },
  "recipients":         ["sre-lead@company.com"],
  "acknowledged_by":    "sre-lead@company.com",
  "acknowledged_at":    "2026-05-21T09:15:00Z",
  "action_taken":       "approved",
  "expires_at":         "2026-05-21T09:42:00Z",
  "created_at":         "2026-05-21T09:12:00Z"
}
```

---

## 21. UI Dashboard and Governance

### 21.1 Dashboard Modules

| Module | Purpose | Key Features |
|---|---|---|
| Incident Board | Real-time incident list | Filter by routing_decision, severity, status; timeline |
| Analysis View | LLM analysis per incident | Known vs Unknown badge, similarity score, citations |
| Approval Queue | Human-in-the-loop | Approve / Reject / Manual - max 3 clicks |
| Audit Trail | Full lifecycle history | Immutable; routing decisions, guardrail warnings |
| KB Explorer | Browse and search KB | Semantic search, entry count, add/edit/re-index |
| Configuration | Feature flag management | Edit system_config; agent MD file viewer |
| K8s Agent Monitor | MVP1 agent status | Pod recycle count, health check results |
| Analytics | MTTR, known vs unknown ratio, confidence trends | Charts, export |

### 21.2 Configuration Panel - All Feature Flags

| UI Control | Config Key | Type | Default |
|---|---|---|---|
| Human Loop Toggle | `human_loop_enabled` | boolean | true (locked in MVP1) |
| Auto-Heal Toggle | `auto_heal_enabled` | boolean | false (Phase 2 only) |
| KB Threshold Slider | `kb_similarity_threshold` | float (0.0-1.0) | 0.75 |
| Primary LLM Toggle | `primary_llm_enabled` | boolean | true |
| Fallback LLM Toggle | `fallback_to_secondary` | boolean | true |
| KB Top-K Spinner | `kb_search_top_k` | integer (1-10) | 5 |
| Bulk Max | `bulk_max_records` | integer (1-100) | 50 |
| Approval Timeout | `approval_timeout_minutes` | integer | 30 |
| Notification Channels | `notification_channels` | string[] | ["slack","email"] |
| RAI Min Confidence | `rai_min_confidence` | float (0.0-1.0) | 0.50 |

### 21.3 KB Explorer - RAG/KB Update Panel

Matches the "RAG / KB Update Panel" from the MVP1 design diagram.

| Feature | Description |
|---|---|
| View wrong suggestions | Filter KB entries flagged by engineer feedback |
| Add/Edit KB entries | Manual entry creation or correction |
| Re-index KB | Trigger POST /api/v1/kb/index/reindex from UI |
| Upload resolutions | CSV upload to POST /api/v1/kb/index/bulk |
| Fix embeddings | Re-embed specific entries with current model |
| Entry count by source | Shows breakdown per source_system |

---

## 22. Task Checklist and Delivery Plan

### Sprint 1 (22 May - 4 Jun 2026) - Foundation

- [ ] Kickoff: design walkthrough and team alignment (22 May - all team)
- [ ] API Ingestion Service design - F1: push-based, schema, JWT auth, validation (Vikram, Shibashish)
- [ ] KB schema and embedding strategy design - F4 (Vikram)
- [ ] MongoDB setup - collections, indexes, credentials (Infra - Karthik)
- [ ] Weaviate schema config on existing OCI instance (Infra - Karthik)
- [ ] VM provisioning and OCI compartment + IAM setup (Infra - Karthik)
- [ ] API Ingestion Service development - F1: push API, MongoDB persistence (Sai Dhinesh, Other Dev)
- [ ] Abstract interfaces defined: IEmbeddingProvider, IVectorDB, ILLMProvider, IActionConnector, ITicketingSystem, INotifier
- [ ] ProviderRegistry bootstrapped: OCI Gen AI + Weaviate + Grok
- [ ] All agent MD files authored
- [ ] AgentConfig loader implemented

### Sprint 1-2 (25 May - 12 Jun 2026) - Embedding and RAG

- [ ] OCI Gen AI embedding connector (OCIGenAIEmbedding) with instance principal auth
- [ ] SEARCH_DOCUMENT vs SEARCH_QUERY input type handling
- [ ] Weaviate connector: store, update, hybrid search, top-K (1024 dimensions)
- [ ] Routing engine: >= 0.75 known, < 0.75 unknown
- [ ] Known Issue Handler: KB retrieval, no LLM
- [ ] Inference endpoint setup (Infra - Karthik)
- [ ] Kubernetes cluster setup (Infra - Karthik)

### Sprint 2-3 (5 Jun - 2 Jul 2026) - LLM and Agents

- [ ] Unknown Issue Handler: LangChain RAG chain, Grok, min 3 recommendations
- [ ] Response parser: JSON extraction, code fence stripping
- [ ] Basic RAI guardrails: confidence threshold, min rec, auto_exec enforcement
- [ ] LangGraph K8s recycler agent: approve -> execute -> verify -> update
- [ ] Kubernetes connector: recycle_pod, scale_deployment, verify health
- [ ] ServiceNow adapter: normalize + write-back
- [ ] Jira adapter: normalize + write-back
- [ ] Manual handling terminal path: rejected - no return to loop
- [ ] Source system write-back endpoint: POST /incidents/{id}/sync
- [ ] Historical data load: POST /kb/index/bulk + POST /kb/index/reindex + GET /kb/index/status
- [ ] Initial KB seeding with historical incidents from ServiceNow/Jira export

### Sprint 3-5 (19 Jun - 10 Jul 2026) - Dashboard and Feedback

- [ ] React dashboard scaffold: Incident Board, Analysis View, Approval Queue
- [ ] Audit Trail module (immutable history view)
- [ ] KB Explorer with add/edit/re-index panel
- [ ] Configuration panel: feature flags + agent MD viewer
- [ ] K8s Agent Monitor (pod recycle count, health check results)
- [ ] Notification service: Slack + email
- [ ] Feedback and Knowledge Loop: KB update after resolution (F9)

### Sprint 5 (17 - 24 Jul 2026) - Testing and Demo

- [ ] Integration tests: 100% critical paths
- [ ] Performance benchmarks: embed API < 500ms, KB search < 300ms, full analyze < 3s
- [ ] Known vs Unknown routing accuracy test (precision at 5)
- [ ] K8s pod recycle end-to-end test (service1 -> service2 scenario)
- [ ] Historical bulk load test: 500 records, verify all indexed
- [ ] UAT with stakeholders
- [ ] PRD migration and demo preparation
- [ ] Sign-off

---
## Appendix A - Environment Variables

```env
# ── OCI ────────────────────────────────────────────────────────────────
OCI_COMPARTMENT_ID=ocid1.compartment.oc1..xxxxx
OCI_GEN_AI_ENDPOINT=https://inference.generativeai.us-chicago-1.oci.oraclecloud.com
OCI_AUTH_TYPE=instance_principal   # or: api_key

# ── MongoDB ─────────────────────────────────────────────────────────────
MONGODB_URI=mongodb://ims-mongo:27017
MONGODB_DATABASE=incident_management

# ── Weaviate (existing OCI instance) ───────────────────────────────────
WEAVIATE_URL=http://<weaviate-oci-ip>:8080
WEAVIATE_API_KEY=<secret>

# ── LLM - Grok (MVP1) ──────────────────────────────────────────────────
GROK_BASE_URL=https://api.x.ai/v1
GROK_API_KEY=<secret>
GROK_MODEL=grok-2-latest
GROK_FALLBACK_MODEL=grok-1

# ── Kubernetes (MVP1) ───────────────────────────────────────────────────
KUBE_CONFIG_PATH=/home/app/.kube/config
KUBE_CONTEXT=oci-production

# ── Kafka ───────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_CONSUMER_GROUP=ims-consumers

# ── Notifications ───────────────────────────────────────────────────────
SLACK_WEBHOOK_URL=https://hooks.slack.com/services/...
SMTP_HOST=smtp.company.com
SMTP_PORT=587
SMTP_USER=ims-notifications@company.com
SMTP_PASSWORD=<secret>

# ── Feature Flags (defaults - overridden by system_config DB) ──────────
HUMAN_LOOP_ENABLED=true
AUTO_HEAL_ENABLED=false
KB_SIMILARITY_THRESHOLD=0.75
KB_SEARCH_TOP_K=5
APPROVAL_TIMEOUT_MINUTES=30
RAI_MIN_CONFIDENCE=0.50
BULK_MAX_RECORDS=50
```

---

## Appendix B - Kafka Topic Configuration

```json
{
  "topics": [
    {
      "name": "incidents.raw",
      "partitions": 6,
      "replication_factor": 2,
      "retention_ms": 604800000,
      "description": "Full raw incident payload from ingestion service"
    },
    {
      "name": "incidents.new",
      "partitions": 6,
      "replication_factor": 2,
      "retention_ms": 604800000,
      "description": "Incident ID + metadata - triggers embedding service"
    },
    {
      "name": "embeddings.ready",
      "partitions": 4,
      "replication_factor": 2,
      "retention_ms": 259200000,
      "description": "Incident ID + 1024-dim vector - triggers KB search"
    },
    {
      "name": "kb.searched",
      "partitions": 4,
      "replication_factor": 2,
      "retention_ms": 259200000,
      "description": "Incident + KB results + routing decision"
    },
    {
      "name": "analysis.complete",
      "partitions": 4,
      "replication_factor": 2,
      "retention_ms": 604800000,
      "description": "Analysis results + recommended actions"
    },
    {
      "name": "approval.requested",
      "partitions": 2,
      "replication_factor": 2,
      "retention_ms": 86400000,
      "description": "Action payload sent to notification service"
    },
    {
      "name": "approval.granted",
      "partitions": 2,
      "replication_factor": 2,
      "retention_ms": 86400000,
      "description": "Engineer approval + approver ID - resumes K8s agent"
    },
    {
      "name": "action.complete",
      "partitions": 4,
      "replication_factor": 2,
      "retention_ms": 604800000,
      "description": "K8s action result + health status - triggers record updates"
    },
    {
      "name": "notifications.dispatch",
      "partitions": 4,
      "replication_factor": 2,
      "retention_ms": 259200000,
      "description": "Notification payload dispatched to Slack, email, dashboard"
    }
  ]
}
```

---

## Appendix C - Directory Structure

```
ims/
├── agents/                         <- Agent MD configuration files
│   ├── embedding_agent.md
│   ├── kb_search_agent.md
│   ├── routing_engine.md
│   ├── known_issue_handler.md
│   ├── unknown_issue_handler.md
│   ├── k8s_recycler.md
│   └── kb_bulk_loader.md
│
├── connectors/                     <- Connector MD configs + Python implementations
│   ├── oci_genai.md     + oci_genai.py
│   ├── weaviate.md      + weaviate.py
│   ├── grok_llm.md      + grok_llm.py
│   ├── kubernetes.md    + kubernetes.py
│   ├── servicenow.md    + servicenow.py
│   ├── jira.md          + jira.py
│   ├── slack.md         + slack.py
│   └── email.md         + email.py
│
├── core/
│   ├── interfaces.py               <- All abstract interfaces
│   ├── registry.py                 <- ProviderRegistry
│   ├── config_loader.py            <- AgentConfig MD parser
│   └── dtos.py                     <- NormalizedIncident, KBResult, ActionRequest, etc.
│
├── services/
│   ├── ingestion/                  <- FastAPI ingestion service
│   │   ├── main.py
│   │   ├── routes.py
│   │   └── validators.py
│   ├── storage/                    <- MongoDB service
│   ├── embedding/                  <- OCI Gen AI embedding service
│   ├── vector_db/                  <- Weaviate service + bulk loader
│   │   ├── search.py
│   │   ├── store.py
│   │   └── bulk_loader.py          <- POST /kb/index/bulk implementation
│   ├── routing/                    <- Known vs Unknown routing engine
│   ├── handlers/
│   │   ├── known_issue.py
│   │   └── unknown_issue.py
│   ├── guardrails/                 <- BasicRAIGuardrails
│   ├── agents/                     <- LangGraph K8s recycler agent
│   ├── inference/                  <- LLM analyzer endpoints
│   ├── notifications/              <- Notification service
│   └── sync/                       <- Source system write-back
│
├── ui/                             <- React 18 + TypeScript dashboard
│   ├── src/
│   │   ├── components/
│   │   │   ├── IncidentBoard/
│   │   │   ├── AnalysisView/
│   │   │   ├── ApprovalQueue/
│   │   │   ├── AuditTrail/
│   │   │   ├── KBExplorer/
│   │   │   ├── Configuration/
│   │   │   ├── K8sMonitor/
│   │   │   └── Analytics/
│   │   └── api/
│
└── tests/
    ├── unit/
    ├── integration/
    └── e2e/
```

---

*Document version: 3.0 — Sole reference document*  
*Supersedes all previous versions*  
*Owner: Platform Engineering / SRE*  
*Review cycle: Per sprint*  
*Next review: Sprint 1 completion — 4 June 2026*
