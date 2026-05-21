# Incident Management System
## Technical Design & Architecture Guide — v2.0

**Version:** 2.0.0  
**Status:** Active  
**Classification:** Internal — Engineering  
**Last Updated:** May 2026  
**Changes from v1.0:** Gaps resolved; OCI Gen AI embeddings (API); agent MD config; abstraction layer; connectors; LangChain vs LangGraph guidance; known/unknown routing; auto-healer scoped.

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
21. [UI Dashboard & Governance](#21-ui-dashboard--governance)
22. [Task Checklist & Delivery Plan](#22-task-checklist--delivery-plan)

---
## 1. Executive Summary

The Incident Management System (IMS) is a cloud-native, AI-augmented platform that ingests operational incidents from any source (ServiceNow, Jira, PagerDuty, custom webhooks), routes them through a RAG pipeline backed by Weaviate, and produces ranked remediation recommendations for human-approved execution.

**MVP1 is strictly human-in-the-loop.** The single automated action permitted in MVP1 is Kubernetes pod recycle for one specific scenario (service1 → service2 broken pipe), executed only after engineer approval. All other actions are recommendation-only.

**Key updates in v2.0:**

| Area | Change |
|---|---|
| Embeddings | OCI Gen AI shared embedding API — Cohere Embed v3 (no local model, zero hosting cost) |
| LLM | Grok specified as MVP1 provider; provider-agnostic abstraction retained for Phase 2 swap |
| Routing | Known Issue (≥0.75 similarity) vs Unknown Issue (<0.75) handler split added |
| Auto-Healer | MVP1 = K8s pod recycle only (one scenario); full LangGraph orchestrator = Phase 2 |
| Agents | All agents configurable via MD files — change behavior without touching code |
| Abstraction | Full interface-based abstraction layer with ProviderRegistry |
| Connectors | Kubernetes, OCI Gen AI, Grok, ServiceNow, Jira — dedicated connector classes |
| LangChain/LangGraph | Clear decision guide — when to use each |

**Technology Stack:**

| Layer | Technology | Notes |
|---|---|---|
| Language | Python 3.11+ | |
| API Framework | FastAPI | |
| Frontend | React 18 + TypeScript | |
| AI Chains | LangChain | RAG pipeline, prompt templates, parsers |
| AI Agents | LangGraph | K8s agent (MVP1), full orchestrator (Phase 2) |
| Embedding | OCI Gen AI — Cohere Embed v3 | Shared API, zero hosting cost |
| LLM | Grok (MVP1) | Abstraction allows swap to OCI Gen AI / Azure OpenAI |
| Message Broker | Apache Kafka | Async inter-service communication |
| Primary Database | MongoDB | Raw incidents, audit trail |
| Vector Database | Weaviate (existing OCI instance) | Knowledge base |
| Hosting | Oracle Cloud Infrastructure (OCI) | |

---

## 2. System Architecture

### 2.1 High-Level Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                     INCIDENT SOURCES                         │
│  ServiceNow │ Jira │ PagerDuty │ Custom Webhook │ Manual     │
└────────────────────────┬─────────────────────────────────────┘
                         │  POST /api/v1/incidents/analyze
                         ▼
┌──────────────────────────────────────────────────────────────┐
│            INGESTION + SOURCE ADAPTER LAYER                  │
│         ITicketingSystem.normalize() → NormalizedIncident    │
└────────────────────────┬─────────────────────────────────────┘
                         │
              ┌──────────▼──────────┐
              │    KAFKA BROKER      │
              └──────────┬──────────┘
       ┌──────────────────┼──────────────────┐
       ▼                  ▼                  ▼
┌────────────┐  ┌──────────────────┐  ┌─────────────────────┐
│  STORAGE   │  │  EMBEDDING SVC   │  │   ROUTING ENGINE     │
│  SERVICE   │  │  OCI Gen AI API  │  │  ≥0.75 → Known       │
│  MongoDB   │  │  Cohere Embed v3 │  │  <0.75 → Unknown     │
└────────────┘  └────────┬─────────┘  └──────────┬──────────┘
                         ▼                        │
              ┌──────────────────┐       ┌────────┴────────┐
              │  VECTOR DB SVC   │       │                 │
              │  Weaviate (OCI)  │    [Known]          [Unknown]
              └────────┬─────────┘       │                 │
                       │ Top-K           ▼                 ▼
                       │         ┌──────────┐    ┌──────────────┐
                       └────────►│  KNOWN   │    │  UNKNOWN     │
                                 │ HANDLER  │    │  HANDLER     │
                                 │(no LLM)  │    │ LangChain    │
                                 └──────────┘    │ RAG + Grok   │
                                      │          └──────┬───────┘
                                      └────────────────-┘
                                                 │
                                         RAI Guardrails
                                                 │
                                    Recommendations + Confidence
                                                 │
                                         ┌───────▼──────┐
                                         │ HUMAN REVIEW │
                                         │  Dashboard   │
                                         └───────┬──────┘
                                         Accept  │  Reject
                                                 │       │
                                         ┌───────▼─┐  ┌──▼──────────┐
                                         │  K8s    │  │  MANUAL     │
                                         │  AGENT  │  │  HANDLING   │
                                         │ (MVP1)  │  │  (terminal) │
                                         └───────┬─┘  └─────────────┘
                                                 │
                                         ┌───────▼──────┐
                                         │  WRITE-BACK  │
                                         │ Source + KB  │
                                         └──────────────┘
```

### 2.2 Service-to-Framework Assignment

| Service | Framework | Reason |
|---|---|---|
| Embedding Service | OCI SDK (direct API call) | Simple API call — no chain needed |
| KB Search Service | Weaviate Python client | Native client — no chain needed |
| Context Builder | LangChain | Prompt template + chain |
| Known Issue Handler | LangChain | Simple retrieval chain, no LLM |
| Unknown Issue Handler | LangChain | Full RAG chain (retriever → prompt → LLM → parser) |
| Response Parser | LangChain | Output parser |
| RAI Guardrails | Python only | Rule-based — no LLM needed |
| K8s Agent (MVP1) | LangGraph | Stateful: approve → execute → verify → update |
| Full Auto-Healer (Phase 2) | LangGraph | Multi-step stateful with human interrupt |
| Feedback Loop | LangChain | Simple KB update chain |

---

## 3. LangChain vs LangGraph — Decision Guide

### 3.1 Mental Model

```
LangChain  =  A pipeline.  Input → step1 → step2 → output.
              Linear or branching, stateless between calls.
              Think: assembly line.

LangGraph  =  A state machine.  Nodes + edges + persistent state.
              Cycles, retries, human interrupts, conditional loops.
              Think: workflow engine with memory.
```

### 3.2 Use LangChain When

Use LangChain for any operation that is a single-pass transformation, stateless between calls, a RAG pipeline, or executes within one round-trip.

```
In this system, use LangChain for:

✓ Building the contextualized prompt (incident + KB citations)
✓ Calling Grok and parsing structured JSON response
✓ Known Issue Handler — retrieve KB result and format for display
✓ Unknown Issue Handler — full RAG chain
✓ Feedback loop — update KB after resolution
✓ Any prompt template management
```

**LangChain pattern — RAG chain for Unknown Issue Handler:**

```python
from langchain.prompts import ChatPromptTemplate
from langchain_core.output_parsers import JsonOutputParser

prompt = ChatPromptTemplate.from_template(INCIDENT_ANALYSIS_PROMPT)
chain  = prompt | llm_provider | JsonOutputParser()

result = chain.invoke({
    "incident_id":     incident["incident_id"],
    "title":           incident["title"],
    "severity":        incident["severity"],
    "description":     incident["description"],
    "error_logs":      format_logs(incident["logs"]),
    "citations":       format_citations(kb_results),
    "citation_count":  len(kb_results)
})
# result is a dict: root_cause, suggested_actions, confidence_score
```

### 3.3 Use LangGraph When

Use LangGraph for operations that require persistent state across steps, a human-in-the-loop interrupt, conditional branching based on prior outcomes, rollback/compensation, or long-running agents.

```
In this system, use LangGraph for:

✓ K8s Pod Recycle Agent (MVP1) — approve → execute → verify → update
✓ Full Auto-Healer Orchestrator (Phase 2)
✓ Any agent that pauses and waits for human approval
✗ NOT for simple RAG chains
✗ NOT for one-shot LLM calls
✗ NOT for embedding or KB search
```

**LangGraph pattern — K8s Recycler Agent:**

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
    terminal:        bool

def request_approval(state: AgentState) -> AgentState:
    send_approval_notification(state["incident_id"], state["action"])
    return {**state, "approval_status": "pending"}

def execute_action(state: AgentState) -> AgentState:
    connector = KubernetesConnector.from_agent_config("agents/k8s_recycler.md")
    result = connector.recycle_pod(
        namespace=state["action"]["target_namespace"],
        deployment=state["action"]["target_resource"]
    )
    return {**state, "exec_result": result}

def verify_health(state: AgentState) -> AgentState:
    connector = KubernetesConnector.from_agent_config("agents/k8s_recycler.md")
    status = connector.check_health(state["action"]["target_resource"])
    return {**state, "health_status": status}

def update_records(state: AgentState) -> AgentState:
    update_incident_db(state["incident_id"], state["exec_result"])
    update_kb_entry(state["incident_id"], state["exec_result"])
    return {**state, "terminal": True}

def handle_rejection(state: AgentState) -> AgentState:
    mark_manual_handling(state["incident_id"])
    return {**state, "terminal": True}

def route_after_approval(state: AgentState) -> str:
    return "execute_action" if state["approval_status"] == "approved" else "handle_rejection"

def route_after_health(state: AgentState) -> str:
    return "update_records" if state["health_status"] == "healthy" else "execute_action"

graph = StateGraph(AgentState)
graph.add_node("request_approval", request_approval)
graph.add_node("execute_action",   execute_action)
graph.add_node("verify_health",    verify_health)
graph.add_node("update_records",   update_records)
graph.add_node("handle_rejection", handle_rejection)
graph.set_entry_point("request_approval")
graph.add_conditional_edges("request_approval", route_after_approval,
    {"execute_action": "execute_action", "handle_rejection": "handle_rejection"})
graph.add_edge("execute_action", "verify_health")
graph.add_conditional_edges("verify_health", route_after_health,
    {"update_records": "update_records", "execute_action": "execute_action"})
graph.add_edge("update_records",   END)
graph.add_edge("handle_rejection", END)

checkpointer = MemorySaver()
app = graph.compile(checkpointer=checkpointer, interrupt_before=["execute_action"])
```

### 3.4 Decision Flowchart

```
Does the task require waiting for a human or an external event?
    YES → LangGraph

Does the task need to retry or branch based on prior step outcomes?
    YES → LangGraph

Does the task maintain state across multiple API calls or minutes/hours?
    YES → LangGraph

Is it a single-pass RAG pipeline (retrieve → prompt → parse)?
    YES → LangChain

Is it a one-shot LLM call with structured output?
    YES → LangChain

Still unsure?
    Can it be written as a Python function with no loops?  → LangChain
    Does it need a state machine diagram to describe it?   → LangGraph
```

---

## 4. Abstraction Layer Design

Every integration point is accessed through a stable interface — never a concrete implementation. This enables swapping any component without changing business logic.

### 4.1 Architecture

```
┌──────────────────────────────────────────────┐
│              BUSINESS LOGIC                  │
│  (handlers, RAG chain, routing, guardrails)  │
└──────────────────┬───────────────────────────┘
                   │  calls only abstract interfaces
                   ▼
┌──────────────────────────────────────────────┐
│            ABSTRACTION LAYER                 │
│  IEmbeddingProvider   IVectorDB              │
│  ILLMProvider         ITicketingSystem       │
│  IActionConnector     INotifier              │
└──────────────────┬───────────────────────────┘
                   │  concrete implementations
                   ▼
┌──────────────────────────────────────────────┐
│             CONNECTOR LAYER                  │
│  OCIGenAIEmbedding    WeaviateVectorDB        │
│  GrokLLM              ServiceNowAdapter       │
│  KubernetesConnector  SlackNotifier           │
└──────────────────────────────────────────────┘
```

### 4.2 Abstract Interfaces

```python
# ── Embedding Provider ──────────────────────────────────────
class IEmbeddingProvider(ABC):
    """
    Current: OCI Gen AI (Cohere Embed v3) — API call.
    Swap candidates: OpenAI text-embedding-3-small, self-hosted MiniLM.
    """
    @abstractmethod
    def embed(self, text: str) -> list[float]: ...

    @abstractmethod
    def embed_batch(self, texts: list[str]) -> list[list[float]]: ...

    @abstractmethod
    def embed_for_search(self, query: str) -> list[float]:
        """Use SEARCH_QUERY input type (different from SEARCH_DOCUMENT)."""
        ...

    @property
    @abstractmethod
    def dimensions(self) -> int: ...

    @property
    @abstractmethod
    def model_id(self) -> str: ...


# ── Vector Database ─────────────────────────────────────────
class IVectorDB(ABC):
    """
    Current: Weaviate (existing OCI instance).
    Swap candidates: Pinecone, pgvector, Qdrant, ChromaDB.
    """
    @abstractmethod
    def store(self, entry: KBEntry, vector: list[float]) -> str: ...

    @abstractmethod
    def update(self, kb_id: str, updates: dict) -> bool: ...

    @abstractmethod
    def search(self, vector: list[float], top_k: int,
               filters: dict | None) -> list[KBResult]: ...

    @abstractmethod
    def delete(self, kb_id: str) -> bool: ...


# ── LLM Provider ────────────────────────────────────────────
class ILLMProvider(ABC):
    """
    Current: Grok (MVP1).
    Swap: OCI Gen AI Cohere Command, Azure OpenAI, Anthropic Claude, Ollama.
    """
    @abstractmethod
    def complete(self, prompt: str, parameters: dict) -> LLMResponse: ...

    @abstractmethod
    def health_check(self) -> bool: ...

    @property
    @abstractmethod
    def provider_name(self) -> str: ...


# ── Ticketing / Source System ────────────────────────────────
class ITicketingSystem(ABC):
    """
    Normalize inbound + write resolution back to source.
    Current: ServiceNowAdapter, JiraAdapter.
    """
    @abstractmethod
    def normalize(self, raw_payload: dict) -> NormalizedIncident: ...

    @abstractmethod
    def write_back(self, incident_id: str, status: str,
                   resolution_notes: str) -> bool: ...

    @abstractmethod
    def source_system_name(self) -> str: ...


# ── Action Connector ─────────────────────────────────────────
class IActionConnector(ABC):
    """
    Execute a remediation action on an external system.
    Current: KubernetesConnector.
    Swap: AnsibleConnector, TerraformConnector, custom HTTP.
    """
    @abstractmethod
    def can_handle(self, action_type: str) -> bool: ...

    @abstractmethod
    def execute(self, action: ActionRequest) -> ActionResult: ...

    @abstractmethod
    def verify(self, action: ActionRequest) -> HealthStatus: ...


# ── Notifier ─────────────────────────────────────────────────
class INotifier(ABC):
    """Current: SlackNotifier, EmailNotifier, DashboardNotifier."""
    @abstractmethod
    def send(self, notification: Notification) -> bool: ...

    @abstractmethod
    def channel_name(self) -> str: ...
```

### 4.3 Provider Registry

```python
class ProviderRegistry:
    """
    Central wiring point. Business logic never instantiates concrete classes.
    To swap any provider: change one line in bootstrap(). Everything else unchanged.
    """
    _registry: dict[str, Any] = {}

    @classmethod
    def register(cls, key: str, instance: Any) -> None:
        cls._registry[key] = instance

    @classmethod
    def get(cls, key: str) -> Any:
        if key not in cls._registry:
            raise ProviderNotConfiguredError(key)
        return cls._registry[key]

    @classmethod
    def bootstrap(cls, config: SystemConfig) -> None:
        """Called once at startup. All wiring here."""

        # Embedding: OCI Gen AI shared API
        # Swap: cls.register("embedding", SelfHostedMiniLMEmbedding())
        cls.register("embedding",
            OCIGenAIEmbedding(
                compartment_id=config.oci_compartment_id,
                model_id="cohere.embed-english-v3.0",
                endpoint=config.oci_gen_ai_endpoint
            )
        )

        # Vector DB: existing Weaviate on OCI
        # Swap: cls.register("vector_db", PineconeVectorDB(...))
        cls.register("vector_db",
            WeaviateVectorDB(url=config.weaviate_url,
                             api_key=config.weaviate_api_key)
        )

        # LLM: Grok (MVP1)
        # Swap: cls.register("llm_primary", OCIGenAILLM(...))
        cls.register("llm_primary",
            GrokLLM(endpoint=config.grok_base_url,
                    api_key=config.grok_api_key,
                    model=config.grok_model)
        )
        cls.register("llm_secondary",
            GrokLLM(endpoint=config.grok_base_url,
                    api_key=config.grok_api_key,
                    model=config.grok_fallback_model)
        )

        # Ticketing adapters
        cls.register("source_servicenow", ServiceNowAdapter(config.servicenow))
        cls.register("source_jira",       JiraAdapter(config.jira))

        # Action connectors
        cls.register("connector_kubernetes",
            KubernetesConnector.from_agent_config("agents/k8s_recycler.md")
        )

        # Notifiers
        cls.register("notifier_slack", SlackNotifier(config.slack_webhook))
        cls.register("notifier_email", EmailNotifier(config.smtp))

# Business logic — always via registry, never direct:
embedding_provider = ProviderRegistry.get("embedding")
vector = embedding_provider.embed(text)
```

### 4.4 Data Transfer Objects

```python
@dataclass
class NormalizedIncident:
    incident_id: str;  external_id: str;   source_system: str
    title: str;        description: str;   severity: str
    category: str;     environment: str;   affected_services: list[str]
    logs: list[LogEntry];  tags: list[str]; metadata: dict; created_at: datetime

@dataclass
class KBEntry:
    incident_id: str;      title: str;             root_cause: str
    resolution_summary: str; suggested_actions: list[dict]
    applied_actions: list[dict]; tags: list[str]
    severity: str; category: str; embedding_text: str

@dataclass
class KBResult:
    kb_id: str;       incident_id: str;      title: str
    root_cause: str;  resolution_summary: str
    suggested_actions: list[dict]; similarity_score: float

@dataclass
class ActionRequest:
    action_id: str;       action_type: str;    target_resource: str
    target_namespace: str; parameters: dict;   approved_by: str
    approved_at: datetime; agent_config_file: str

@dataclass
class ActionResult:
    action_id: str;  status: str;  detail: str
    executed_at: datetime;  rollback_cmd: str | None

@dataclass
class LLMResponse:
    root_cause: str;  impact_assessment: str;  suggested_actions: list[dict]
    confidence_score: float; citations_used: list[str]
    raw_text: str;  model_used: str;  latency_ms: int
```

---

## 5. Agent Configuration via MD Files

Every agent in IMS is configured through a Markdown file using the same pattern as Claude's skill system — agents read their configuration from natural language descriptions. Changing an MD file changes agent behavior without modifying code.

**Structure of every agent MD file:**

```markdown
---
name: <agent-name>
type: <langchain_chain | langgraph_agent | connector>
version: 1.0
enabled: true
---

## Description
Natural language description of what this agent does and why.

## Trigger Conditions
When is this agent invoked? What conditions activate it?

## Tools Available
What connectors or APIs this agent may call.

## Constraints
What this agent is NOT allowed to do — enforced at runtime.

## Configuration
key: value pairs — parsed and injected at runtime.
env vars resolved via ${VAR_NAME} syntax.

## Input Schema
Expected input fields.

## Output Schema
What the agent returns.

## Examples
Example inputs and expected outputs.
```

### 5.1 `agents/embedding_agent.md`

```markdown
---
name: embedding_agent
type: langchain_chain
version: 1.0
enabled: true
---

## Description
Generates a semantic embedding vector for an incident by calling the OCI Gen AI
Cohere Embed v3 API. This is a stateless API call — no local model is loaded or
hosted. The agent constructs an embedding text string from the incident fields
and sends it to the OCI shared endpoint.

## Trigger Conditions
Triggered after incident stored in MongoDB (Kafka: incidents.new).
Also on-demand via POST /api/v1/embeddings/{incident_id}.

## Tools Available
- OCI Gen AI Embedding API (cohere.embed-english-v3.0) — via IEmbeddingProvider
- MongoDB read (to fetch incident if only ID is provided)

## Constraints
- Must NOT call any LLM — embedding generation only
- Must NOT store the vector locally — pass downstream to kb_search_agent
- Text input capped at 2048 characters (OCI token limit buffer)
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
incident: object (optional — fetched from MongoDB if absent)

## Output Schema
incident_id: string
model_id: string
dimensions: integer
embedding: float[]
embedding_text: string
generated_at: datetime
```

### 5.2 `agents/kb_search_agent.md`

```markdown
---
name: kb_search_agent
type: langchain_chain
version: 1.0
enabled: true
---

## Description
Searches the Weaviate knowledge base using hybrid search (vector + BM25) to
find the most similar historical incidents. Returns top-K results with similarity
scores. The routing engine uses the top score to decide Known vs Unknown path.

## Tools Available
- Weaviate Vector DB (existing OCI instance — read only)

## Constraints
- Must return at least 1 result even if similarity is low
- Must include similarity_score in every result
- Must NOT modify any KB entries — read only
- Results sorted descending by similarity_score

## Configuration
top_k: 5
similarity_threshold_known: 0.75
hybrid_alpha: 0.75
weaviate_class: IncidentKB
timeout_ms: 300
```

### 5.3 `agents/known_issue_handler.md`

```markdown
---
name: known_issue_handler
type: langchain_chain
version: 1.0
enabled: true
---

## Description
Handles incidents where KB similarity >= 0.75. Retrieves historical resolution
steps directly from the KB result. The LLM is NOT called for known issues —
this saves cost and latency. Presents the matched resolution to the engineer
for review and approval.

## Trigger Conditions
Triggered when routing_decision == "known_issue" (top KB score >= 0.75).

## Tools Available
- Weaviate Vector DB (read — to enrich KB result if needed)
- MongoDB read
- No LLM calls permitted

## Constraints
- Must NOT call any LLM
- Human approval is MANDATORY — auto-execution never permitted
- If engineer rejects, route to unknown_issue_handler
- Must display similarity score alongside historical resolution

## Configuration
min_display_similarity: 0.75
require_explicit_approval: true
show_source_incident_link: true
```

### 5.4 `agents/unknown_issue_handler.md`

```markdown
---
name: unknown_issue_handler
type: langchain_chain
version: 1.0
enabled: true
---

## Description
Handles novel incidents (KB similarity < 0.75). Calls the primary LLM (Grok)
with a fully enriched prompt: incident + logs + up to 5 KB citations. Returns
minimum 3 ranked recommendations with confidence scores. If engineer rejects all
recommendations, routes to manual_handling — no return to AI loop.

## Trigger Conditions
Triggered when routing_decision == "unknown_issue" (top KB score < 0.75).
Also triggered if engineer rejects the known_issue_handler recommendation.

## Tools Available
- LLM Provider (primary: Grok via ILLMProvider, fallback: secondary Grok model)
- MongoDB read; Weaviate read (partial KB citations)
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

### 5.5 `agents/k8s_recycler.md`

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
reschedules), runs a health check, and reports outcome.

Uses LangGraph because it requires:
- Human approval interrupt (pause and wait for engineer, then resume)
- Multi-step: request_approval → execute → verify → update
- Retry logic (retry recycle once if health check fails)
- Persistent state for full audit trail

## Trigger Conditions
Triggered when: incident category is infrastructure/kubernetes AND
recommended action_type is "recycle_pod" AND human notification sent.

## Tools Available
- Kubernetes API via KubernetesConnector (see connectors/kubernetes.md)
- MongoDB write; Weaviate write
- Notification Service

## Constraints
- Must NEVER execute without explicit human approval (approval_status == "approved")
- Must NOT recycle more than one deployment per incident
- Must perform health check after recycle
- Maximum 1 retry if health check fails
- Approval expires after ${APPROVAL_TIMEOUT_MINUTES} minutes

## Configuration
max_retries: 1
approval_timeout_minutes: 30
health_check_wait_seconds: 30
kube_context: ${KUBE_CONTEXT}
kube_config_path: ${KUBE_CONFIG_PATH}
allowed_namespaces:
  - production
  - staging
denied_namespaces:
  - kube-system
  - kube-public

## LangGraph State Transitions
request_approval → [approved] → execute_action → verify_health
                                                      │
                                             [healthy] → update_records → END
                                             [degraded] → execute_action (retry x1)
               → [rejected] → handle_rejection → END
```

### 5.6 `agents/routing_engine.md`

```markdown
---
name: routing_engine
type: langchain_chain
version: 1.0
enabled: true
---

## Description
Routes incident to correct handler based on top KB similarity score.
Rule-based — no LLM call.

  Score >= threshold  →  known_issue_handler
  Score <  threshold  →  unknown_issue_handler

## Configuration
similarity_threshold: 0.75
```

### 5.7 Agent Config Loader — Pseudo Code

```python
import yaml, re, os
from pathlib import Path

class AgentConfig:
    def __init__(self, path: str):
        raw = Path(path).read_text()
        fm_match = re.match(r"^---\n(.*?)\n---", raw, re.DOTALL)
        self._fm       = yaml.safe_load(fm_match.group(1)) if fm_match else {}
        self._sections = {}
        parts = re.split(r"^## (.+)$", raw, flags=re.MULTILINE)
        for i in range(1, len(parts), 2):
            self._sections[parts[i].strip().lower()] = parts[i + 1].strip()

    def get(self, key: str, default=None):
        config_text = self._sections.get("configuration", "")
        match = re.search(rf"^{key}:\s*(.+)$", config_text, re.MULTILINE)
        if match:
            val = match.group(1).strip()
            val = re.sub(r"\$\{(\w+)\}", lambda m: os.environ.get(m.group(1), ""), val)
            return _auto_cast(val)
        return default

    @property
    def name(self) -> str:       return self._fm.get("name", "unknown")
    @property
    def enabled(self) -> bool:   return self._fm.get("enabled", True)
    @property
    def agent_type(self) -> str: return self._fm.get("type", "langchain_chain")
    def constraints(self) -> list[str]:
        return [l.lstrip("- ").strip()
                for l in self._sections.get("constraints","").splitlines()
                if l.strip().startswith("-")]
```

---

## 6. Connector Architecture

### 6.1 Kubernetes Connector

```markdown
# connectors/kubernetes.md
---
name: kubernetes_connector
type: connector
version: 1.0
---

## Configuration
kube_config_path: ${KUBE_CONFIG_PATH}
kube_context: ${KUBE_CONTEXT}
connection_timeout_seconds: 10
pod_restart_grace_period_seconds: 30
health_check_retries: 3
health_check_interval_seconds: 10

## Supported Actions
- recycle_pod
- scale_deployment
- restart_deployment
- get_pod_status
```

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
            context=cfg.get("kube_context")
        )
        self._v1      = client.CoreV1Api()
        self._apps_v1 = client.AppsV1Api()

    def can_handle(self, action_type: str) -> bool:
        return action_type in {"recycle_pod","scale_deployment","restart_deployment"}

    def execute(self, action: ActionRequest) -> ActionResult:
        self._validate_namespace(action.target_namespace)
        if action.action_type == "recycle_pod":
            return self._recycle_pod(action)
        elif action.action_type == "scale_deployment":
            return self._scale_deployment(action)
        raise UnsupportedActionError(action.action_type)

    def _recycle_pod(self, action: ActionRequest) -> ActionResult:
        pods = self._v1.list_namespaced_pod(
            namespace=action.target_namespace,
            label_selector=f"app={action.target_resource}"
        )
        count = 0
        for pod in pods.items:
            self._v1.delete_namespaced_pod(
                name=pod.metadata.name,
                namespace=action.target_namespace,
                grace_period_seconds=self._cfg.get("pod_restart_grace_period_seconds", 30)
            )
            count += 1
        return ActionResult(action.action_id, "success",
            f"{count} pods deleted — K8s will reschedule",
            datetime.utcnow(), None)

    def verify(self, action: ActionRequest) -> HealthStatus:
        import time
        for _ in range(self._cfg.get("health_check_retries", 3)):
            time.sleep(self._cfg.get("health_check_interval_seconds", 10))
            pods = self._v1.list_namespaced_pod(
                namespace=action.target_namespace,
                label_selector=f"app={action.target_resource}"
            )
            if all(p.status.phase == "Running" for p in pods.items):
                return HealthStatus("healthy", datetime.utcnow())
        return HealthStatus("degraded", datetime.utcnow())

    def _validate_namespace(self, ns: str):
        denied  = self._cfg.get("denied_namespaces") or []
        allowed = self._cfg.get("allowed_namespaces") or []
        if ns in denied or (allowed and ns not in allowed):
            raise NamespaceDeniedError(f"Namespace {ns!r} not permitted by k8s_recycler.md")

    def _scale_deployment(self, action: ActionRequest) -> ActionResult:
        replicas = action.parameters.get("replicas", 2)
        self._apps_v1.patch_namespaced_deployment_scale(
            name=action.target_resource,
            namespace=action.target_namespace,
            body={"spec": {"replicas": replicas}}
        )
        return ActionResult(action.action_id, "success",
            f"Scaled to {replicas} replicas", datetime.utcnow(),
            f"kubectl scale deploy/{action.target_resource} --replicas=<prev> -n {action.target_namespace}")
```

### 6.2 OCI Gen AI Connector (Embedding API)

```markdown
# connectors/oci_genai.md
---
name: oci_genai_connector
type: connector
version: 1.0
---

## Description
Calls OCI Generative AI Service for embedding generation using the shared
Cohere Embed v3 endpoint. Pure API call — no local model. Zero hosting cost.
Uses instance principal auth (recommended on OCI VMs) or API key.

## Configuration
service_endpoint: ${OCI_GEN_AI_ENDPOINT}
compartment_id: ${OCI_COMPARTMENT_ID}
auth_type: instance_principal
model_id: cohere.embed-english-v3.0
input_type_ingest: search_document
input_type_search: search_query
dimensions: 1024
truncate: END
batch_size: 96
```

```python
import oci
from oci.generative_ai_inference import GenerativeAiInferenceClient
from oci.generative_ai_inference.models import EmbedTextDetails, OnDemandServingMode

class OCIGenAIEmbedding(IEmbeddingProvider):

    def __init__(self, compartment_id: str, model_id: str, endpoint: str,
                 auth_type: str = "instance_principal"):
        self._compartment_id = compartment_id
        self._model_id = model_id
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
            truncate=EmbedTextDetails.TRUNCATE_END
        )
        return self._client.embed_text(details).data.embeddings[0]

    def embed_batch(self, texts: list[str]) -> list[list[float]]:
        """Auto-chunks batches > 96 (OCI limit)."""
        all_vectors = []
        for i in range(0, len(texts), 96):
            chunk = texts[i:i+96]
            details = EmbedTextDetails(
                inputs=chunk,
                serving_mode=OnDemandServingMode(model_id=self._model_id),
                compartment_id=self._compartment_id,
                input_type=EmbedTextDetails.INPUT_TYPE_SEARCH_DOCUMENT,
                truncate=EmbedTextDetails.TRUNCATE_END
            )
            all_vectors.extend(self._client.embed_text(details).data.embeddings)
        return all_vectors

    @property
    def dimensions(self) -> int: return 1024

    @property
    def model_id(self) -> str: return self._model_id
```

### 6.3 Grok LLM Connector

```markdown
# connectors/grok_llm.md
---
name: grok_llm_connector
type: connector
version: 1.0
---

## Description
Calls Grok LLM API (xAI) via OpenAI-compatible endpoint.
LangChain ChatOpenAI with custom base_url.
To swap to OCI Gen AI or Azure OpenAI: replace this connector only.

## Configuration
base_url: ${GROK_BASE_URL}
api_key: ${GROK_API_KEY}
model: grok-2-latest
temperature: 0.2
max_tokens: 1500
timeout_seconds: 30
```

```python
from langchain_openai import ChatOpenAI

class GrokLLM(ILLMProvider):
    def __init__(self, endpoint: str, api_key: str, model: str):
        self._model_name = model
        self._llm = ChatOpenAI(
            base_url=endpoint, api_key=api_key, model=model,
            temperature=0.2, max_tokens=1500, timeout=30)

    def complete(self, prompt: str, parameters: dict = None) -> LLMResponse:
        import time
        t0 = time.time()
        raw = self._llm.invoke(prompt)
        return LLMResponse(raw_text=raw.content, model_used=self._model_name,
                           latency_ms=int((time.time()-t0)*1000),
                           root_cause="", impact_assessment="",
                           suggested_actions=[], confidence_score=0.0,
                           citations_used=[])

    def health_check(self) -> bool:
        try: self._llm.invoke("ping"); return True
        except Exception: return False

    @property
    def provider_name(self) -> str: return "grok"
```

### 6.4 Source System Adapters

```python
class ServiceNowAdapter(ITicketingSystem):
    def normalize(self, raw: dict) -> NormalizedIncident:
        return NormalizedIncident(
            incident_id   = f"ims-{generate_id()}",
            external_id   = raw["number"],
            source_system = "servicenow",
            title         = raw["short_description"],
            description   = raw["description"],
            severity      = {"1":"P1","2":"P2","3":"P3","4":"P4"}.get(raw["priority"],"P3"),
            category      = self._map_category(raw["category"]),
            environment   = raw.get("u_environment","production"),
            affected_services = raw.get("u_affected_services","").split(","),
            logs          = self._extract_logs(raw.get("work_notes","")),
            tags          = raw.get("u_tags","").split(","),
            metadata      = {"source_url": f"{self._base_url}/incident.do?sys_id={raw['sys_id']}",
                             "source_created_at": raw["sys_created_on"],
                             "custom_fields": raw},
            created_at    = datetime.utcnow()
        )

    def write_back(self, incident_id: str, status: str, notes: str) -> bool:
        incident = get_incident(incident_id)
        return self._sn_client.patch(
            f"/api/now/table/incident/{incident['metadata']['sys_id']}",
            json={"state": self._map_status(status),
                  "close_notes": notes,
                  "u_ims_incident_id": incident_id}
        ).status_code == 200

    def source_system_name(self) -> str: return "servicenow"


class JiraAdapter(ITicketingSystem):
    def normalize(self, raw: dict) -> NormalizedIncident:
        f = raw["fields"]
        return NormalizedIncident(
            incident_id   = f"ims-{generate_id()}",
            external_id   = raw["key"],
            source_system = "jira",
            title         = f["summary"],
            description   = f.get("description",""),
            severity      = self._map_priority(f["priority"]["name"]),
            category      = self._map_issue_type(f["issuetype"]["name"]),
            environment   = f.get("environment","production"),
            affected_services = self._extract_services(f),
            logs          = self._extract_logs(f),
            tags          = f.get("labels",[]),
            metadata      = {"source_url": f"{self._base_url}/browse/{raw['key']}",
                             "custom_fields": f},
            created_at    = datetime.utcnow()
        )

    def write_back(self, incident_id: str, status: str, notes: str) -> bool:
        incident = get_incident(incident_id)
        tid = self._get_transition_id(incident["external_id"], "Done")
        self._jira_client.post(
            f"/rest/api/3/issue/{incident['external_id']}/transitions",
            json={"transition": {"id": tid}})
        self._jira_client.post(
            f"/rest/api/3/issue/{incident['external_id']}/comment",
            json={"body": {"type":"doc","content":[
                {"type":"paragraph","content":[{"type":"text","text":f"[IMS] {notes}"}]}
            ]}})
        return True

    def source_system_name(self) -> str: return "jira"
```

### 6.5 Connector Registry Summary

| Connector File | Interface | MVP1 | Action |
|---|---|---|---|
| `connectors/oci_genai.md` | `IEmbeddingProvider` | Yes | Embed via OCI Gen AI Cohere API |
| `connectors/weaviate.md` | `IVectorDB` | Yes | Store/search KB (existing OCI instance) |
| `connectors/grok_llm.md` | `ILLMProvider` | Yes | LLM inference via Grok |
| `connectors/kubernetes.md` | `IActionConnector` | Yes (one scenario) | Pod recycle, scale, health check |
| `connectors/servicenow.md` | `ITicketingSystem` | Yes | Normalize + write-back to ServiceNow |
| `connectors/jira.md` | `ITicketingSystem` | Yes | Normalize + write-back to Jira |
| `connectors/slack.md` | `INotifier` | Yes | Approval requests + status updates |
| `connectors/email.md` | `INotifier` | Yes | Email notifications |
| `connectors/oci_gen_ai_llm.md` | `ILLMProvider` | Phase 2 | OCI Gen AI Cohere Command |
| `connectors/azure_openai.md` | `ILLMProvider` | Phase 2 | Azure OpenAI |

---

## 7. API Specification

### 7.1 MVP1 Facade Endpoint

MVP1 exposes one combined endpoint matching the design diagram, backed by the individual sub-service chain:

```
POST /api/v1/incidents/analyze
```

**Response `200`:**
```json
{
  "incident_id":        "ims-20260521-a3f9c",
  "routing_decision":   "known_issue",
  "top_kb_similarity":  0.91,
  "handler":            "known_issue_handler",
  "recommendations": [{
    "rank": 1, "action_type": "recycle_pod",
    "target_resource": "payment-service",
    "confidence": 0.91,
    "rationale": "Identical issue in INC0009876 resolved via pod recycle",
    "source_kb_id": "kb-uuid-001",
    "auto_exec_permitted": false
  }],
  "guardrail_passed":        true,
  "guardrail_warnings":      [],
  "requires_human_approval": true
}
```

### 7.2 All Endpoints

| # | Method | Endpoint | Description |
|---|---|---|---|
| 0 | POST | `/api/v1/incidents/analyze` | MVP1 facade — combined synchronous |
| 1 | POST | `/api/v1/incidents` | Push single incident |
| 2 | POST | `/api/v1/incidents/bulk` | Push up to 50 incidents |
| 3 | PUT | `/api/v1/incidents/{id}` | Update incident |
| 4 | GET | `/api/v1/incidents/{id}` | Retrieve incident |
| 5 | POST | `/api/v1/store` | Store in MongoDB |
| 6 | PUT | `/api/v1/store/{id}` | Update MongoDB record |
| 7 | POST | `/api/v1/embeddings/{id}` | Call OCI Gen AI embed API |
| 8 | POST | `/api/v1/kb/entries` | Store in Weaviate |
| 9 | PUT | `/api/v1/kb/entries/{id}` | Update Weaviate entry |
| 10 | POST | `/api/v1/kb/entries/search` | Hybrid search top-K |
| 11 | POST | `/api/v1/analyzer/primary` | Grok primary inference |
| 12 | POST | `/api/v1/analyzer/secondary` | Grok secondary fallback |
| 13 | POST | `/api/v1/agents/orchestrator/incidents` | LangGraph orchestrator (Phase 2) |
| 14 | POST | `/api/v1/agents/http` | K8s action execution (MVP1) |
| 15 | POST | `/api/v1/incidents/notifications` | Post notification |
| 16 | PUT | `/api/v1/incidents/notifications/{id}` | Update notification |
| 17 | GET | `/api/v1/incidents/notifications/{id}` | Get notification |
| 18 | POST | `/api/v1/incidents/{id}/sync` | Write-back to source system |

---

## 8. Non-Functional Requirements

| Category | Requirement | Target |
|---|---|---|
| Availability | System uptime | 99.5% |
| Latency | Full analyze (p95) | < 3s (OCI embed + Weaviate + Grok) |
| Latency | KB search alone (p95) | < 300ms |
| Throughput | Bulk ingestion (50 records) | < 10s |
| Scalability | Kafka consumer horizontal scaling | Configurable replicas |
| Cost | Embedding | OCI Gen AI shared — zero dedicated hosting |
| Configurability | Agents via MD files | No code change for behavior update |
| Security | API auth | JWT / API key |
| Audit | All state changes | Full trail in MongoDB |
| Hosting | Cloud | OCI |

### 8.1 Feature Flags

| Flag | Default | Notes |
|---|---|---|
| `human_loop_enabled` | `true` | MVP1: always true |
| `auto_heal_enabled` | `false` | Phase 2 only |
| `primary_llm_enabled` | `true` | Use Grok primary |
| `fallback_to_secondary` | `true` | Fallback on primary failure |
| `kb_similarity_threshold` | `0.75` | Known vs Unknown cutoff |
| `kb_search_top_k` | `5` | KB results per search |
| `approval_timeout_minutes` | `30` | Auto-expire approvals |
| `notification_channels` | `["slack","email"]` | Active channels |

---

## 9. End-to-End Workflow

### 9.1 MVP1 Process Flow

```
Step 01: Incident Pushed
         POST /api/v1/incidents/analyze
              │
              ▼
Step 02: Normalize via Source Adapter
         ITicketingSystem.normalize()  →  NormalizedIncident
              │
              ▼
Step 03: Store Raw Incident
         POST /api/v1/store  →  MongoDB (status: "received")
              │
              ▼
Step 04: Generate Embedding (OCI Gen AI API call)
         POST /api/v1/embeddings/{incident_id}
         OCIGenAIEmbedding.embed(build_embedding_text(incident))
         Returns 1024-dim Cohere vector
              │
              ▼
Step 05: Search Knowledge Base
         POST /api/v1/kb/entries/search
         Weaviate hybrid search → top-5 results
              │
              ▼
Step 06: Route by Similarity Score
         ┌──────────────────────────────────────────────┐
         │  top_score >= 0.75  →  KNOWN ISSUE HANDLER   │
         │  top_score <  0.75  →  UNKNOWN ISSUE HANDLER │
         └──────────────────────────────────────────────┘
              │
         ┌────┴───────────────────────────────┐
         │                                    │
    [KNOWN: no LLM]                    [UNKNOWN: LLM]
         │                                    │
Step 06a: Retrieve KB resolution   Step 06b: LangChain RAG chain
          Skip LLM (fast, cheap)             Grok → min 3 recommendations
              │                                    │
              └──────────────┬─────────────────────┘
                             ▼
Step 07: RAI Guardrails
         confidence >= 0.50, min 1 recommendation, auto_exec = false
              │
              ▼
Step 08: Store Analysis
         PUT /api/v1/store/{id}   (MongoDB)
         POST /api/v1/kb/entries  (Weaviate new entry)
              │
              ▼
Step 09: Return Recommendations to caller / Dashboard
              │
              ▼
Step 10: Human Review
         ┌────────────────────────────────────────────────┐
         │  Accept → proceed to Step 11                   │
         │  Reject → MANUAL_HANDLING (terminal, no loop)  │
         └────────────────────────────────────────────────┘
              │ [Accepted]
              ▼
Step 11: K8s Pod Recycle (MVP1 — one scenario only)
         POST /api/v1/agents/http
         LangGraph: execute_action → verify_health → update_records
              │
              ▼
Step 12: Update + Write-Back
         PUT  /api/v1/store/{id}          (status: resolved)
         PUT  /api/v1/kb/entries/{id}     (KB updated with outcome)
         POST /api/v1/incidents/{id}/sync (source system write-back)
              │
              ▼
Step 13: Notifications + Dashboard
```

### 9.2 Manual Handling Path (Terminal — No Return to Loop)

```
Engineer rejects ALL recommendations
         │
         ▼
Status → "manual_handling"
audit_trail: { "action": "rejected_to_manual",
               "detail": "AI loop disabled for this ticket" }
         │
         ▼
Engineer resolves manually → marks complete in dashboard
         │
         ▼
Feedback captured → KB updated with manual_resolution: true
```

### 9.3 Kafka Topic Map

| Topic | Producer | Consumer | Payload |
|---|---|---|---|
| `incidents.raw` | Ingestion | Storage | Raw incident |
| `incidents.new` | Ingestion | Embedding | Incident ID |
| `embeddings.ready` | Embedding | Vector DB | ID + vector |
| `kb.searched` | Vector DB | Routing Engine | Incident + KB results |
| `analysis.complete` | Handler | Storage + K8s Agent | Analysis + actions |
| `approval.requested` | K8s Agent | Notification | Action payload |
| `approval.granted` | Notification | K8s Agent | Approval + approver |
| `action.complete` | K8s Agent | Storage + Vector DB | Action result |
| `notifications.dispatch` | Notification | Dashboard/Slack/Email | Notification |

---

## 10. Database Design — MongoDB

### 10.1 Collections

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
        datetime expires_at
        datetime created_at
    }
    system_config {
        ObjectId _id
        string key
        string value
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
    incidents ||--o{ notifications : "triggers"
    incidents ||--o{ audit_log : "logged in"
```

### 10.2 Incident Status Values

```
received          → stored, pipeline not started
in_progress       → processing
analyzing         → embedding / KB search / LLM running
pending_approval  → recommendations ready, awaiting human
healing           → K8s agent executing
resolved          → closed via AI-assisted path
manual_handling   → human rejected AI (terminal)
closed            → final state (either path)
```

### 10.3 Indexes

```javascript
db.incidents.createIndex({ "incident_id": 1 }, { unique: true })
db.incidents.createIndex({ "external_id": 1, "source_system": 1 })
db.incidents.createIndex({ "status": 1, "severity": 1 })
db.incidents.createIndex({ "routing_decision": 1 })
db.incidents.createIndex({ "created_at": -1 })
```

---

## 11. Database Design — Weaviate Vector DB

### 11.1 Setup — Existing Instance (MVP1)

```python
def configure_existing_weaviate(client):
    """MVP1: configure schema only — instance already exists on OCI."""
    assert client.is_ready(), "Weaviate not reachable"
    if not client.schema.exists("IncidentKB"):
        client.schema.create_class(INCIDENT_KB_SCHEMA)
        print("IncidentKB class created on existing Weaviate")
    else:
        existing = client.schema.get("IncidentKB")
        check_schema_compatibility(existing, INCIDENT_KB_SCHEMA)
    count = (client.query.aggregate("IncidentKB")
             .with_meta_count().do()
             ["data"]["Aggregate"]["IncidentKB"][0]["meta"]["count"])
    print(f"Existing KB entries: {count}")
```

### 11.2 Weaviate Class Definition

Dimensions changed to 1024 to match OCI Gen AI Cohere Embed v3.

```json
{
  "class": "IncidentKB",
  "vectorizer": "none",
  "vectorIndexType": "hnsw",
  "vectorIndexConfig": { "distance": "cosine", "ef": 128,
                         "efConstruction": 200, "maxConnections": 64 },
  "properties": [
    { "name": "incidentId",        "dataType": ["text"],    "indexFilterable": true },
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

Note: `_vector` field = `float[1024]` (OCI Gen AI Cohere Embed v3).

---

## 12. JSON Schema Reference

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "IMS Incident — Universal Schema",
  "type": "object",
  "required": ["source_system", "external_id", "title", "severity"],
  "properties": {
    "source_system": { "type": "string",
      "enum": ["servicenow","jira","pagerduty","opsgenie","custom"] },
    "external_id":   { "type": "string" },
    "title":         { "type": "string", "maxLength": 500 },
    "description":   { "type": "string" },
    "severity": { "type": "string",
      "enum": ["P1","P2","P3","P4","critical","high","medium","low"] },
    "category": { "type": "string",
      "enum": ["infrastructure","application","security","network","database","other"] },
    "environment": { "type": "string",
      "enum": ["production","staging","development","dr"] },
    "affected_services": { "type": "array", "items": { "type": "string" } },
    "tags": { "type": "array", "items": { "type": "string" } },
    "metadata": {
      "type": "object",
      "properties": {
        "source_url":        { "type": "string", "format": "uri" },
        "source_created_at": { "type": "string", "format": "date-time" },
        "custom_fields":     { "type": "object" }
      }
    },
    "logs": {
      "type": "array",
      "items": {
        "type": "object",
        "required": ["timestamp", "level", "message"],
        "properties": {
          "log_id":    { "type": "string" },
          "timestamp": { "type": "string", "format": "date-time" },
          "level": { "type": "string",
            "enum": ["TRACE","DEBUG","INFO","WARN","ERROR","FATAL"] },
          "source":  { "type": "string" },
          "message": { "type": "string" },
          "host":    { "type": "string" },
          "trace_id": { "type": "string" },
          "structured_data": { "type": "object" }
        }
      }
    }
  }
}
```

---

## 13. Embedding Strategy — OCI Gen AI API

### 13.1 Model Selection

| Model | Dimensions | Cost | Hosting | Latency | Decision |
|---|---|---|---|---|---|
| **OCI Gen AI Cohere Embed v3** | **1024** | **Zero (shared)** | **None** | ~200ms | **Selected** |
| all-MiniLM-L6-v2 (self-hosted) | 384 | VM cost | Required | ~5ms | Not selected |
| OpenAI text-embedding-3-small | 1536 | Per-call | None | ~100ms | Not selected |
| Cohere Embed API (direct) | 1024 | Per-call | None | ~100ms | Phase 2 fallback |

**Rationale:** OCI Gen AI shared embeddings provide zero hosting cost, no model maintenance, native OCI service integration (same compartment, same auth), and higher-quality 1024-dimensional vectors. The ~200ms latency overhead is acceptable within the 3s overall target.

### 13.2 Embedding Text Construction

```python
def build_embedding_text(incident: NormalizedIncident) -> str:
    """Text sent to OCI Gen AI for document indexing (SEARCH_DOCUMENT type)."""
    parts = [
        f"Title: {incident.title}",
        f"Category: {incident.category}",
        f"Severity: {incident.severity}",
        f"Environment: {incident.environment}",
        f"Description: {incident.description[:400]}",
    ]
    if incident.affected_services:
        parts.append("Affected: " + ", ".join(incident.affected_services))
    error_logs = [l.message for l in incident.logs
                  if l.level in ("ERROR","FATAL")][:3]
    if error_logs:
        parts.append("Errors: " + " | ".join(error_logs))
    if incident.tags:
        parts.append("Tags: " + ", ".join(incident.tags))
    return "\n".join(parts)

def build_search_query_text(incident: NormalizedIncident) -> str:
    """Shorter text for search-time queries (SEARCH_QUERY type)."""
    return f"{incident.title}. {incident.description[:200]}"
```

### 13.3 Embedding Pipeline

```python
async def run_embedding_pipeline(incident_id: str) -> dict:
    incident = await mongo_client.get_incident(incident_id)
    embedding_text = build_embedding_text(incident)
    provider = ProviderRegistry.get("embedding")    # OCIGenAIEmbedding
    vector   = provider.embed(embedding_text)        # OCI API call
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

### 14.1 Hybrid Search — Top-5

```python
def search_kb(incident: NormalizedIncident, top_k: int = 5) -> list[KBResult]:
    provider = ProviderRegistry.get("embedding")
    vector_db = ProviderRegistry.get("vector_db")
    search_vector = provider.embed_for_search(
        build_search_query_text(incident))   # SEARCH_QUERY type
    return vector_db.search(
        vector=search_vector,
        top_k=top_k,
        filters={"category": incident.category, "severity": incident.severity}
    )
```

### 14.2 Context Builder

```python
def build_context(incident: NormalizedIncident, results: list[KBResult]) -> dict:
    return {
        "incident": incident,
        "citations": [{
            "citation_number": i+1, "kb_id": r.kb_id,
            "incident_title": r.title, "root_cause": r.root_cause,
            "resolution": r.resolution_summary, "actions": r.suggested_actions,
            "similarity": round(r.similarity_score, 3)
        } for i, r in enumerate(results[:5])]
    }
```

### 14.3 KB Update After Resolution

```python
def update_kb_post_resolution(kb_id: str, incident: dict,
                               handler: str, manual: bool = False):
    ProviderRegistry.get("vector_db").update(kb_id, {
        "resolutionSummary": incident.get("resolution_notes",""),
        "appliedActions":    json.dumps(incident.get("auto_heal_actions",[])),
        "handlerUsed":       handler,
        "manualResolution":  manual,
        "resolvedAt":        incident.get("resolved_at"),
        "confidenceScore":   incident["analysis"].get("confidence_score",0)
    })
```

---

## 15. Known vs Unknown Issue Routing

### 15.1 Routing Logic

```python
def route_incident(kb_results: list[KBResult],
                   incident: NormalizedIncident) -> RoutingDecision:
    threshold = float(get_config("kb_similarity_threshold", 0.75))
    top_score = kb_results[0].similarity_score if kb_results else 0.0
    decision  = "known_issue" if top_score >= threshold else "unknown_issue"
    append_audit(incident.incident_id, "routed",
                 f"{decision} (score={top_score:.3f}, threshold={threshold})")
    return RoutingDecision(decision=decision, top_score=top_score)
```

### 15.2 Known Issue Handler

```python
def handle_known_issue(incident: NormalizedIncident,
                       top_result: KBResult) -> HandlerResponse:
    """No LLM call. Retrieve historical resolution from KB."""
    return HandlerResponse(
        handler="known_issue",
        incident_id=incident.incident_id,
        kb_id=top_result.kb_id,
        similarity_score=top_result.similarity_score,
        recommendations=[{
            "rank": i+1,
            "action_type": act["action_type"],
            "target_resource": act.get("target_resource"),
            "target_namespace": act.get("target_namespace"),
            "rationale": f"Historical: {top_result.incident_id} "
                         f"(similarity: {top_result.similarity_score:.2f})",
            "confidence": top_result.similarity_score,
            "source_kb_id": top_result.kb_id,
            "auto_exec_permitted": False
        } for i, act in enumerate(top_result.suggested_actions)],
        requires_human_approval=True,
        auto_exec_permitted=False
    )
```

### 15.3 Unknown Issue Handler (LangChain RAG)

```python
INCIDENT_ANALYSIS_PROMPT = """
You are an expert SRE and incident response specialist.

## Current Incident
- ID: {incident_id} | Title: {title} | Severity: {severity}
- Category: {category} | Affected: {affected_services}
- Description: {description}
- Error Logs: {error_logs}

## Historical Context ({citation_count} partial matches)
{citations}

## Instructions
Return ONLY valid JSON — no preamble, no markdown fences:
{{
  "root_cause": "string",
  "impact_assessment": "string",
  "suggested_actions": [
    {{ "rank": 1, "action_type": "string", "target_resource": "string",
       "target_namespace": "string", "parameters": {{}},
       "rationale": "string", "confidence": 0.0 }}
  ],
  "confidence_score": 0.0,
  "citations_used": ["kb_id"]
}}
Provide minimum 3 suggested_actions ranked by priority.
"""

def handle_unknown_issue(incident: NormalizedIncident,
                         kb_results: list[KBResult]) -> HandlerResponse:
    llm    = ProviderRegistry.get("llm_primary")
    prompt = ChatPromptTemplate.from_template(INCIDENT_ANALYSIS_PROMPT)
    chain  = prompt | llm._llm | JsonOutputParser()
    ctx    = build_context(incident, kb_results)
    try:
        result = chain.invoke({
            "incident_id": incident.incident_id, "title": incident.title,
            "severity": incident.severity, "category": incident.category,
            "description": incident.description[:400],
            "affected_services": ", ".join(incident.affected_services),
            "error_logs": format_error_logs(incident.logs),
            "citation_count": len(ctx["citations"]),
            "citations": format_citations(ctx["citations"])
        })
    except Exception:
        llm2   = ProviderRegistry.get("llm_secondary")
        chain2 = prompt | llm2._llm | JsonOutputParser()
        result = chain2.invoke(...)
    for a in result.get("suggested_actions",[]):
        a["auto_exec_permitted"] = False
    return HandlerResponse(handler="unknown_issue",
        incident_id=incident.incident_id,
        recommendations=result["suggested_actions"],
        confidence_score=result["confidence_score"],
        citations_used=result["citations_used"],
        requires_human_approval=True, auto_exec_permitted=False)
```

---

## 16. LLM Inference Pipeline

### 16.1 Provider Configuration

```env
# Grok (MVP1)
GROK_BASE_URL=https://api.x.ai/v1
GROK_API_KEY=<secret>
GROK_MODEL=grok-2-latest
GROK_FALLBACK_MODEL=grok-1

# To swap to OCI Gen AI LLM (Phase 2 — change registry bootstrap only):
# OCI_LLM_MODEL=cohere.command-r-plus
# OCI_LLM_ENDPOINT=${OCI_GEN_AI_ENDPOINT}
```

### 16.2 Fallback Logic

```python
async def invoke_inference(context: dict) -> LLMResponse:
    primary_ok  = get_config("primary_llm_enabled", True)
    fallback_ok = get_config("fallback_to_secondary", True)
    if primary_ok:
        try:    return await _call_llm("llm_primary", context)
        except LLMProviderError as e:
            logger.warning(f"Primary LLM failed: {e}")
            if fallback_ok: return await _call_llm("llm_secondary", context)
            raise
    elif fallback_ok: return await _call_llm("llm_secondary", context)
    else: raise RuntimeError("All LLM endpoints disabled")
```

### 16.3 Response Parser

```python
def parse_llm_response(raw: str) -> dict:
    cleaned = re.sub(r"^```json\s*|\s*```$", "", raw.strip(), flags=re.MULTILINE).strip()
    try: return json.loads(cleaned)
    except json.JSONDecodeError as e:
        raise ValueError(f"LLM returned non-JSON: {e}. Raw: {raw[:300]}")
```

---

## 17. Basic RAI Guardrails

```python
class BasicRAIGuardrails:
    """
    MVP1: three rules only.
    Post-MVP1: PII detection, content moderation, prompt injection detection.
    """
    MIN_CONFIDENCE = float(get_config("rai_min_confidence", 0.50))

    @classmethod
    def validate(cls, response: HandlerResponse,
                 incident: NormalizedIncident) -> HandlerResponse:
        warnings = []

        # Rule 1: Confidence threshold
        if response.confidence_score < cls.MIN_CONFIDENCE:
            warnings.append(
                f"Low confidence ({response.confidence_score:.2f} < {cls.MIN_CONFIDENCE}). "
                "Manual review recommended.")

        # Rule 2: At least one recommendation
        if not response.recommendations:
            warnings.append("No recommendations returned. Routing to manual handling.")

        # Rule 3: auto_exec always False — enforced, not configurable in MVP1
        for a in response.recommendations:
            if a.get("auto_exec_permitted") is True:
                a["auto_exec_permitted"] = False
                warnings.append("auto_exec_permitted overridden to False by RAI guardrails.")

        response.guardrail_warnings = warnings
        response.guardrail_passed   = len(warnings) == 0
        return response
```

---

## 18. Auto-Healer — MVP1 Scope vs Phase 2

### 18.1 MVP1 — K8s Pod Recycle Only

One scenario. Human approval required. LangGraph agent.

```
service1 → service2 (DOWN: broken-pipe / 503)
         │
         ▼
Recommendation: recycle_pod (target: service2)
         │
         ▼
Engineer approves in dashboard
         │
         ▼
LangGraph k8s_recycler:
  1. KubernetesConnector.recycle_pod("production", "service2")
  2. Wait 30s
  3. KubernetesConnector.verify("service2")  → health check
  4. MongoDB + Weaviate KB updated
         │
         ▼
Incident resolved
```

### 18.2 Phase 2 — Full LangGraph Orchestrator

| Capability | MVP1 | Phase 2 |
|---|---|---|
| Action types | Pod recycle only | recycle, scale, restart, configmap, custom HTTP |
| Orchestration | Direct call post-approval | LangGraph multi-node state machine |
| Human loop | Always required | Configurable (`human_loop_enabled` flag) |
| Rollback | None | Automated on failure |
| Multi-service | No | Yes |
| External runbooks | No | Ansible, Terraform, custom scripts |

```
Phase 2 LangGraph state machine:

START
  │
  ├─ [human_loop=true]  → request_approval → [approved] → execute
  │                                       → [rejected]  → manual → END
  ├─ [human_loop=false] → execute directly
  │
  execute:
  ├─ action_1 → verify_1 → [success] → action_2 (if multi-step)
  │                      → [failure] → rollback_1 → escalate → END
  └─ final_verify → update_all → notify → END
```

**Phase 2 requires:** `POST /api/v1/agents/orchestrator/incidents`

---

## 19. Source System Write-Back

### 19.1 API

```
POST /api/v1/incidents/{incident_id}/sync
```

Called automatically at resolution (Step 12). Uses `ITicketingSystem.write_back()` via ProviderRegistry.

### 19.2 Write-Back Flow

```python
async def sync_to_source(incident_id: str):
    incident = await get_incident(incident_id)
    source   = incident["source_system"]
    adapter  = ProviderRegistry.get(f"source_{source}")
    success  = adapter.write_back(
        incident_id      = incident_id,
        status           = incident["status"],
        resolution_notes = incident.get("resolution_notes","")
    )
    append_audit(incident_id, "synced_to_source",
                 f"Write-back to {source}: {'success' if success else 'failed'}")
```

---

## 20. Notification System

### 20.1 Notification Types

| Type | Trigger | Channel | Audience |
|---|---|---|---|
| `incident_received` | Incident ingested | Dashboard | SRE |
| `analysis_complete` | Recommendations ready | Dashboard + Slack | SRE |
| `approval_required` | Awaiting approval | Dashboard + Email + Slack | Approver |
| `action_approved` | Approved | Dashboard | SRE |
| `action_rejected` | Rejected → manual | Dashboard | SRE |
| `action_executed` | K8s action done | Dashboard + Slack | SRE |
| `incident_resolved` | Closed | Dashboard + Email | Stakeholders |
| `escalation` | Approval timeout / failure | Email + PagerDuty | On-Call |

---

## 21. UI Dashboard & Governance

### 21.1 Modules

| Module | Key Features |
|---|---|
| Incident Board | Filter by routing_decision, severity, status; timeline view |
| Analysis View | Known vs Unknown badge, similarity score, citations |
| Approval Queue | Approve / Reject / Manual — max 3 clicks |
| Audit Trail | Immutable; shows routing decisions and guardrail warnings |
| KB Explorer | Semantic search, view/re-index panel, add/edit entries |
| Configuration | Feature flags (system_config), agent MD viewer |
| K8s Agent Monitor | Pod recycle count, health check results (MVP1) |
| Analytics | MTTR, known vs unknown ratio, confidence trends |

### 21.2 Configuration Panel

| UI Control | Config Key | Notes |
|---|---|---|
| Human Loop Toggle | `human_loop_enabled` | MVP1: locked true |
| Auto-Heal Toggle | `auto_heal_enabled` | Phase 2 only |
| KB Threshold Slider | `kb_similarity_threshold` | 0.0–1.0; default 0.75 |
| LLM Primary Toggle | `primary_llm_enabled` | Grok primary |
| Fallback Toggle | `fallback_to_secondary` | Secondary Grok |
| KB Top-K | `kb_search_top_k` | 1–10 |
| Approval Timeout | `approval_timeout_minutes` | Default 30 |
| Notification Channels | `notification_channels` | slack, email |

---

## 22. Task Checklist & Delivery Plan

### Sprint 1 (22 May – 4 Jun) — Foundation

- [ ] Kickoff: design walkthrough and team alignment (22 May)
- [ ] API Ingestion Service design (F1): push-based, schema, JWT auth, validation
- [ ] KB schema and embedding strategy design (F4)
- [ ] MongoDB setup — Infra (Karthik)
- [ ] Weaviate schema config on existing OCI instance — Infra (Karthik)
- [ ] VM + OCI compartment setup — Infra (Karthik)
- [ ] API Ingestion Service development (F1): push API, MongoDB persistence
- [ ] Abstract interfaces defined (`IEmbeddingProvider`, `IVectorDB`, `ILLMProvider`, `IActionConnector`, `ITicketingSystem`, `INotifier`)
- [ ] ProviderRegistry bootstrapped with OCI Gen AI + Weaviate + Grok
- [ ] All agent MD files authored for all agents
- [ ] AgentConfig loader implemented

### Sprint 1–2 (25 May – 12 Jun) — Embedding + RAG

- [ ] OCI Gen AI embedding connector (`OCIGenAIEmbedding`) + instance principal auth
- [ ] Embedding pipeline with SEARCH_DOCUMENT / SEARCH_QUERY type differentiation
- [ ] Weaviate connector (store, update, hybrid search, top-K) — 1024 dimensions
- [ ] Routing engine (≥0.75 → known, <0.75 → unknown)
- [ ] Known Issue Handler (no LLM, KB retrieval only)
- [ ] Inference endpoint setup — Infra (Karthik)
- [ ] Kubernetes instance setup — Infra (Karthik)

### Sprint 2–3 (5 Jun – 2 Jul) — LLM + Agents

- [ ] Unknown Issue Handler (LangChain RAG chain, Grok, min 3 recommendations)
- [ ] Response parser (JSON extraction, code fence stripping)
- [ ] Basic RAI guardrails (confidence threshold, min 1 rec, auto_exec enforcement)
- [ ] LangGraph K8s recycler agent (approve → execute → verify → update)
- [ ] Kubernetes connector (recycle_pod, scale_deployment, verify health)
- [ ] ServiceNow adapter (normalize + write-back)
- [ ] Jira adapter (normalize + write-back)
- [ ] Manual handling terminal path (rejected → no return to loop)
- [ ] Source system write-back endpoint (`/sync`)

### Sprint 3–5 (19 Jun – 10 Jul) — Dashboard + Feedback

- [ ] React dashboard: Incident Board, Analysis View, Approval Queue
- [ ] Audit Trail module
- [ ] KB Explorer with add/edit/re-index panel
- [ ] Configuration panel (feature flags + agent MD viewer)
- [ ] K8s Agent Monitor
- [ ] Notification service (Slack + email)
- [ ] Feedback & Knowledge Loop — KB update after resolution (F9)

### Sprint 5 (17–24 Jul) — Testing + Demo

- [ ] Integration tests — 100% critical paths
- [ ] Performance benchmarks: embed < 500ms, KB search < 300ms
- [ ] Known vs Unknown routing accuracy (precision@5)
- [ ] K8s pod recycle end-to-end (service1 → service2 scenario)
- [ ] UAT with stakeholders
- [ ] PRD migration and demo
- [ ] Sign-off

---

## Appendix A — Environment Variables

```env
# OCI
OCI_COMPARTMENT_ID=ocid1.compartment.oc1..xxxxx
OCI_GEN_AI_ENDPOINT=https://inference.generativeai.us-chicago-1.oci.oraclecloud.com
OCI_AUTH_TYPE=instance_principal

# MongoDB
MONGODB_URI=mongodb://ims-mongo:27017
MONGODB_DATABASE=incident_management

# Weaviate (existing OCI instance)
WEAVIATE_URL=http://<weaviate-oci-ip>:8080
WEAVIATE_API_KEY=<secret>

# Grok (MVP1)
GROK_BASE_URL=https://api.x.ai/v1
GROK_API_KEY=<secret>
GROK_MODEL=grok-2-latest
GROK_FALLBACK_MODEL=grok-1

# Kubernetes
KUBE_CONFIG_PATH=/home/app/.kube/config
KUBE_CONTEXT=oci-production

# Kafka
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_CONSUMER_GROUP=ims-consumers

# Notifications
SLACK_WEBHOOK_URL=https://hooks.slack.com/services/...
SMTP_HOST=smtp.company.com
SMTP_PORT=587

# Feature flags
HUMAN_LOOP_ENABLED=true
AUTO_HEAL_ENABLED=false
KB_SIMILARITY_THRESHOLD=0.75
KB_SEARCH_TOP_K=5
APPROVAL_TIMEOUT_MINUTES=30
```

---

## Appendix B — Directory Structure

```
ims/
├── agents/                    ← All agent MD configuration files
│   ├── embedding_agent.md
│   ├── kb_search_agent.md
│   ├── known_issue_handler.md
│   ├── unknown_issue_handler.md
│   ├── k8s_recycler.md
│   └── routing_engine.md
├── connectors/                ← Connector MD configs + Python implementations
│   ├── oci_genai.md  + oci_genai.py
│   ├── weaviate.md   + weaviate.py
│   ├── grok_llm.md   + grok_llm.py
│   ├── kubernetes.md + kubernetes.py
│   ├── servicenow.md + servicenow.py
│   ├── jira.md       + jira.py
│   ├── slack.md      + slack.py
│   └── email.md      + email.py
├── core/
│   ├── interfaces.py          ← Abstract interfaces
│   ├── registry.py            ← ProviderRegistry
│   ├── config_loader.py       ← AgentConfig MD parser
│   └── dtos.py                ← NormalizedIncident, KBResult, ActionRequest, etc.
├── services/
│   ├── ingestion/
│   ├── storage/
│   ├── embedding/
│   ├── vector_db/
│   ├── routing/
│   ├── handlers/
│   ├── guardrails/
│   ├── agents/
│   ├── notifications/
│   └── sync/
├── ui/                        ← React + TypeScript dashboard
└── tests/
```

---

*Document owned by: Platform Engineering / SRE*  
*Version: 2.0.0 — All v1.0 gaps resolved*  
*Next review: Sprint 1 completion — 4 June 2026*
