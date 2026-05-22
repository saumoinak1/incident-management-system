# Incident Management System
## Technical Design and Architecture Guide

**Version:** 4.0
**Status:** Active — Sole Reference Document
**Classification:** Internal Engineering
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
   - [7.1 API Overview Table](#71-api-overview-table)
   - [7.2 Facade Endpoint](#72-facade-endpoint)
   - [7.3 Ingestion APIs](#73-ingestion-apis)
   - [7.4 Storage APIs](#74-storage-apis)
   - [7.5 Embedding API](#75-embedding-api)
   - [7.6 Knowledge Base APIs](#76-knowledge-base-apis)
   - [7.7 Historical Data Load APIs](#77-historical-data-load-apis)
   - [7.8 LLM Inference APIs](#78-llm-inference-apis)
   - [7.9 Auto-Healer APIs](#79-auto-healer-apis)
   - [7.10 Notification APIs](#710-notification-apis)
   - [7.11 Source Write-Back API](#711-source-write-back-api)
8. [Non-Functional Requirements](#8-non-functional-requirements)
9. [End-to-End Workflow](#9-end-to-end-workflow)
10. [Database Design — MongoDB](#10-database-design--mongodb)
11. [Database Design — Weaviate Vector DB](#11-database-design--weaviate-vector-db)
12. [JSON Schema Reference](#12-json-schema-reference)
13. [Tokenization — How It Works](#13-tokenization--how-it-works)
14. [Embedding Strategy — OCI Gen AI API](#14-embedding-strategy--oci-gen-ai-api)
15. [Embedding Model Comparison](#15-embedding-model-comparison)
16. [Knowledge Base Operations](#16-knowledge-base-operations)
17. [Three-Zone Similarity Routing](#17-three-zone-similarity-routing)
18. [LLM Inference Pipeline](#18-llm-inference-pipeline)
19. [Basic RAI Guardrails](#19-basic-rai-guardrails)
20. [Auto-Healer — MVP1 Scope vs Phase 2](#20-auto-healer--mvp1-scope-vs-phase-2)
21. [Source System Write-Back](#21-source-system-write-back)
22. [Notification System](#22-notification-system)
23. [UI Dashboard and Governance](#23-ui-dashboard-and-governance)
24. [Task Checklist and Delivery Plan](#24-task-checklist-and-delivery-plan)
- [Appendix A — Environment Variables](#appendix-a--environment-variables)
- [Appendix B — Kafka Topic Configuration](#appendix-b--kafka-topic-configuration)
- [Appendix C — Directory Structure](#appendix-c--directory-structure)

---

## 1. Executive Summary

The Incident Management System (IMS) is a cloud-native, AI-augmented platform that ingests operational incidents from any source system, routes them through a three-zone similarity pipeline backed by Weaviate, and produces ranked remediation recommendations for human-approved execution.

**MVP1 is strictly human-in-the-loop.** The only automated action in MVP1 is Kubernetes pod recycle for one specific scenario (service1 calls service2, service2 is down), executed only after engineer approval. All other actions are recommendation-only.

### 1.1 Three-Zone Routing Architecture

The routing engine uses three zones based on KB similarity score, rather than a simple binary threshold. This is the pattern used by production RAG systems to balance cost, latency, and accuracy.

```
Zone 1 — score > 0.90  — HIGH CONFIDENCE MATCH
  Direct Known Handler. No LLM call. Retrieve and serve historical resolution.
  Fast (< 400ms). Zero token cost. Used for obvious repeats.

Zone 2 — 0.60 to 0.90  — UNCERTAIN ZONE
  LLM Relevance Check. Short, cheap LLM call to verify the match.
  Question: "Is this actually the same root cause as the KB entry?"
  If yes  -> Known Handler path (historical resolution).
  If no   -> Full RAG generation (Unknown Handler).

Zone 3 — score < 0.60  — NOVEL INCIDENT
  Full RAG Unknown Handler. LangChain chain with Grok.
  Minimum 3 ranked recommendations generated from scratch.
```

### 1.2 Core Capabilities

| Capability | Description |
|---|---|
| Incident Ingestion | REST API — single, bulk (50), and combined facade endpoint |
| Source Normalisation | Adapters for ServiceNow, Jira; plug-and-play via ITicketingSystem |
| Raw Storage | MongoDB stores original JSON payload plus IMS metadata |
| Tokenization | OCI Gen AI Cohere Embed v3 BPE tokenizer — 512 tokens max per input |
| Embedding | OCI Gen AI shared API — Cohere Embed v3 (1024-dim, zero hosting cost) |
| Semantic Search | Weaviate hybrid search (vector + BM25) — top-K with similarity score |
| Zone 1 Known Path | Score > 0.90 — retrieve historical resolution, skip LLM entirely |
| Zone 2 Relevance Check | Score 0.60–0.90 — LLM relevance verification, then route accordingly |
| Zone 3 RAG Path | Score < 0.60 — LangChain RAG + Grok — min 3 recommendations |
| Historical Data Load | Bulk indexing of historical resolved incidents to seed Weaviate KB |
| Dual LLM Inference | Primary + secondary (fallback) Grok endpoints |
| Basic RAI Guardrails | Confidence threshold, minimum recommendations, auto-exec enforcement |
| K8s Auto-Heal (MVP1) | LangGraph agent — pod recycle after human approval (one scenario) |
| Human-in-the-Loop | Mandatory approval gate; manual handling terminal path |
| Source Write-Back | Resolution status pushed back to ServiceNow/Jira on close |
| Dashboard | React governance, approval queue, KB explorer, configuration, analytics |

### 1.3 Technology Stack

| Layer | Technology | Notes |
|---|---|---|
| Language | Python 3.11+ | |
| API Framework | FastAPI | |
| Frontend | React 18 + TypeScript | |
| AI Chains | LangChain | RAG pipeline, prompt templates, output parsers |
| AI Agents | LangGraph | K8s recycler (MVP1); full orchestrator (Phase 2) |
| Tokenizer | Cohere BPE (inside OCI Gen AI API) | Invisible to IMS — handled server-side |
| Embedding | OCI Gen AI — Cohere Embed v3 | Shared API; zero hosting cost; 1024-dim |
| LLM | Grok (MVP1) | OpenAI-compatible; abstraction allows swap |
| Message Broker | Apache Kafka | Async inter-service communication |
| Primary Database | MongoDB | Raw incidents, analysis, audit trail, config |
| Vector Database | Weaviate (existing OCI instance) | Knowledge base; cosine distance; HNSW |
| Hosting | Oracle Cloud Infrastructure (OCI) | |
| Containerisation | Docker / Kubernetes | |

### 1.4 Team and Timeline

| Person | Role | Availability |
|---|---|---|
| Shibashish | Project Executor + Python Dev | 2 hrs/day |
| Vikram | Architect + Python Dev | 2 hrs/day |
| Sai Dhinesh | Python Dev | 6 hrs/day |
| Other Developer | Python Dev | 4 hrs/day |
| Karthik (Infra) | Infra Team | Parallel track |
| Moinak | Design/Architecture | OOO 25 May – 6 Jun |

Sprint 1 starts 22 May 2026. Five sprints. End date 24 July 2026.
Total effort: 467 PH (copilot-adjusted, 30% productivity gain). Infra: 48 PH parallel.

---
## 2. System Architecture

### 2.1 High-Level Architecture — Three-Zone Routing

```
+------------------------------------------------------------------------+
|                        INCIDENT SOURCES                                |
|  ServiceNow | Jira | PagerDuty | Custom Webhook | Manual Push          |
+-----------------------------------+------------------------------------+
                                    | POST /api/v1/incidents/analyze
                                    v
+------------------------------------------------------------------------+
|                INGESTION + SOURCE ADAPTER LAYER                        |
|            ITicketingSystem.normalize() -> NormalizedIncident          |
+-----------------------------------+------------------------------------+
                                    |
                         +----------v----------+
                         |    KAFKA BROKER      |
                         +----------+----------+
        +-----------------+----------+-----------+----------------+
        v                            v                            v
+----------------+       +--------------------+       +----------+-------+
|  STORAGE SVC   |       |   EMBEDDING SVC    |       |  ROUTING ENGINE  |
|  MongoDB       |       |   Step 1:          |       |                  |
|  raw + audit   |       |   Tokenize text    |       |  score > 0.90    |
+----------------+       |   (OCI BPE, 512t)  |       |  -> Zone 1       |
                         |   Step 2:          |       |                  |
                         |   Embed via        |       |  0.60 - 0.90     |
                         |   OCI Gen AI API   |       |  -> Zone 2       |
                         |   SEARCH_DOCUMENT  |       |                  |
                         |   -> 1024-dim vec  |       |  score < 0.60    |
                         +--------+-----------+       |  -> Zone 3       |
                                  |                   +---+-+--+---------+
                                  v                       | |  |
                         +--------------------+           | |  |
                         |  VECTOR DB SVC     |<----------+ |  |
                         |  Weaviate (OCI)    | hybrid search|  |
                         |  SEARCH_QUERY vec  |              |  |
                         +--------+-----------+              |  |
                                  |                          |  |
                    +------+------+                          |  |
                    |      |      |                          |  |
                    v      v      v                          |  |
              [>0.90]  [0.60-0.90]  [<0.60]                 |  |
                 |         |           |                     |  |
                 v         v           v                     |  |
        +--------+  +------+----+  +---+----------+         |  |
        | ZONE 1 |  |  ZONE 2   |  |   ZONE 3     |         |  |
        | Known  |  | LLM Relev.|  |  Unknown     |         |  |
        | Direct |  | Check:    |  |  Handler     |         |  |
        | No LLM |  | "same     |  |  LangChain   |         |  |
        | < 400ms|  |  issue?"  |  |  RAG + Grok  |         |  |
        +---+----+  +--+----+---+  |  min 3 recs  |         |  |
            |          |    |      +---+----------+         |  |
            |       [yes]  [no]        |                    |  |
            |          |    |          |                    |  |
            |          v    +----------+                    |  |
            |        Known              Unknown             |  |
            |        Handler            Handler             |  |
            +----------+-------------------+               |  |
                        |                                   |  |
                RAI Guardrails                              |  |
                (confidence, min recs, auto_exec=false)     |  |
                        |                                   |  |
            Recommendations + Confidence Scores             |  |
                        |                                   |  |
                +-------v--------+                          |  |
                |  HUMAN REVIEW  |                          |  |
                |  (mandatory)   |                          |  |
                +---+-------+----+                          |  |
            Accept  |       |  Reject                       |  |
                    |       |                               |  |
            +-------v--+  +-v---------------------+        |  |
            | K8s AGENT|  | MANUAL HANDLING       |        |  |
            | LangGraph|  | terminal, no AI loop  |        |  |
            +-------+--+  +-----------------------+        |  |
                    |                                       |  |
            +-------v-----------------+                    |  |
            | UPDATE + WRITE-BACK     |                    |  |
            | MongoDB | Weaviate KB   |                    |  |
            | Source system sync      |                    |  |
            +-------------------------+                    |  |
```

### 2.2 Tokenization and Embedding Pipeline (Detailed)

```
Raw incident text (title + description + logs + tags + services)
                        |
                        v
+-----------------------------------------------------------------------+
|                  TEXT PREPARATION LAYER (IMS code)                   |
|                                                                       |
|  build_embedding_text(incident):                                      |
|    Title: Database connection pool exhausted in payment-service       |
|    Category: infrastructure                                           |
|    Severity: P1                                                       |
|    Environment: production                                            |
|    Description: Payment service failing with JDBC timeout...         |
|    Affected services: payment-service, order-service                  |
|    Error messages: HikariPool-1 - Connection not available...         |
|    Tags: database, connection-pool, p1                                |
|                                                                       |
|  Cap at 400 chars per field. Total target: under 512 tokens.          |
+----------------------------------+------------------------------------+
                                   |
                                   v  HTTP POST to OCI Gen AI endpoint
+-----------------------------------------------------------------------+
|                OCI GEN AI API — COHERE EMBED v3                       |
|                                                                       |
|  STEP 1: TOKENIZATION (inside API, invisible to IMS)                  |
|                                                                       |
|  Text -> Cohere BPE tokenizer                                         |
|  "HikariPool-1" -> ["Hikari", "Pool", "-", "1"]  (~4 tokens)          |
|  "JDBC"         -> ["JDBC"]                       (~1 token)           |
|  "30000ms"      -> ["300", "00", "ms"]            (~3 tokens)          |
|  "payment"      -> ["payment"]                    (~1 token)           |
|                                                                       |
|  Each unique subword piece gets an integer ID:                        |
|  "payment" -> 12847                                                   |
|  "service" -> 4201                                                    |
|  "JDBC"    -> 28934                                                   |
|                                                                       |
|  Token sequence: [12847, 4201, 28934, 8821, 2341, ...]               |
|  Max 512 tokens. Truncated at END if over limit.                      |
|                                                                       |
|  STEP 2: TRANSFORMER ENCODING                                         |
|                                                                       |
|  Token IDs -> Embedding lookup -> Position encoding                   |
|  -> 24 layers of multi-head self-attention                            |
|    (every token attends to every other token in the sequence)         |
|  -> Feed-forward networks                                             |
|  -> [CLS] token pooling or mean pooling                               |
|                                                                       |
|  STEP 3: PROJECTION                                                   |
|                                                                       |
|  Hidden state (768 or 1024 internal) -> linear projection -> 1024-dim |
|                                                                       |
|  OUTPUT: one single float vector [0.021, -0.134, 0.089, ...]         |
|          1024 values. Fixed size regardless of input length.          |
|          This is the SEMANTIC FINGERPRINT of the entire incident.     |
+----------------------------------+------------------------------------+
                                   |
                                   v
+-----------------------------------------------------------------------+
|                IMS RECEIVES THE VECTOR                                |
|                                                                       |
|  embedding = [0.021, -0.134, 0.089, 0.312, -0.005, ...]              |
|  len(embedding) = 1024  (always)                                      |
|  dtype: float32  (4 bytes each = 4096 bytes per incident vector)      |
|                                                                       |
|  For INDEXING:  input_type = SEARCH_DOCUMENT  (when storing to KB)    |
|  For SEARCHING: input_type = SEARCH_QUERY     (when querying KB)      |
|  These produce DIFFERENT vector spaces. Never mix them.               |
+----------------------------------+------------------------------------+
                                   |
                                   v
                   Stored in Weaviate IncidentKB class
                   or used as query vector for hybrid search
```

### 2.3 Historical Data Load Path

```
HISTORICAL INCIDENTS (CSV / ServiceNow export / Jira bulk export)
         |
         v
POST /api/v1/kb/index/bulk      POST /api/v1/kb/index/reindex
         |                                   |
         v                                   v
  Source Adapter                   Fetch all from MongoDB
  normalize() each record          Re-embed with current model
         |                                   |
         +------------------+---------------+
                            v
       OCI Gen AI Embed API (batch 96 per call — SEARCH_DOCUMENT)
                            |
                            v
       Weaviate bulk_import (HNSW indexed, cosine distance)
                            |
                            v
GET /api/v1/kb/index/status -> entry count, failures, zone coverage report
```

### 2.4 Service-to-Framework Assignment

| Service | Framework | Reason |
|---|---|---|
| Tokenization | OCI Gen AI API (internal) | Invisible to IMS — server-side |
| Embedding | OCI SDK direct call | Stateless API call |
| KB Search | Weaviate Python client | Native client |
| Context Builder | LangChain | Prompt template composition |
| Zone 1 Known Handler | LangChain | Retrieval chain, no LLM |
| Zone 2 Relevance Check | LangChain | Short LLM call, structured JSON output |
| Zone 3 RAG Handler | LangChain | Full RAG (retriever -> prompt -> LLM -> parser) |
| RAI Guardrails | Pure Python | Rule-based, no LLM |
| K8s Agent (MVP1) | LangGraph | Stateful: approve -> execute -> verify -> update |
| Full Auto-Healer (Phase 2) | LangGraph | Multi-step, rollback, human interrupt |
| Historical Bulk Loader | Python + OCI SDK | Batch processing |

---
## 3. LangChain vs LangGraph — Decision Guide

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

### 3.2 IMS Assignment

| Use Case | Framework | Why |
|---|---|---|
| Zone 1 Known Handler | LangChain | Format KB result, no state needed |
| Zone 2 Relevance Check | LangChain | One-shot LLM call with JSON output |
| Zone 3 RAG Handler | LangChain | retrieve -> prompt -> LLM -> JSON, one pass |
| Response parser | LangChain | Pure transform, stateless |
| KB feedback loop | LangChain | One-shot write after resolution |
| K8s Pod Recycle (MVP1) | LangGraph | Human interrupt, retry, persistent audit |
| Full Auto-Healer (Phase 2) | LangGraph | Multi-step, rollback, multi-service |

### 3.3 LangChain Code Patterns

**Zone 2 — LLM Relevance Check (short cheap call):**
```python
from langchain.prompts import ChatPromptTemplate
from langchain_core.output_parsers import JsonOutputParser

RELEVANCE_PROMPT = """
You are an SRE assistant. Decide if a KB entry describes the same root cause
as the incoming incident. Return ONLY valid JSON — no preamble, no fences.

Incoming incident:
  Title:       {title}
  Description: {description}
  Error logs:  {error_logs}

KB entry candidate:
  Title:       {kb_title}
  Root cause:  {kb_root_cause}
  Resolution:  {kb_resolution}
  Similarity score from vector search: {similarity_score}

Return: {{ "matched": true|false, "confidence": 0.0-1.0, "reason": "string" }}
Only return matched=true if the ROOT CAUSE is genuinely the same, not just
similar symptoms. Minimum 1 sentence for reason.
"""

def zone2_relevance_check(incident, kb_result, similarity_score):
    chain = ChatPromptTemplate.from_template(RELEVANCE_PROMPT) \
            | ProviderRegistry.get("llm_primary")._llm \
            | JsonOutputParser()
    return chain.invoke({
        "title":          incident.title,
        "description":    incident.description[:300],
        "error_logs":     format_error_logs(incident.logs, max_lines=3),
        "kb_title":       kb_result.title,
        "kb_root_cause":  kb_result.root_cause,
        "kb_resolution":  kb_result.resolution_summary,
        "similarity_score": round(similarity_score, 3)
    })
    # Returns: { matched: bool, confidence: float, reason: str }
```

**Zone 3 — Full RAG chain:**
```python
INCIDENT_ANALYSIS_PROMPT = """
You are an expert SRE and incident response specialist.

## Current Incident
- Incident ID:   {incident_id}
- Title:         {title}
- Severity:      {severity}
- Category:      {category}
- Affected:      {affected}
- Description:   {description}
- Error Logs:    {error_logs}

## Historical Context ({citation_count} partial matches from KB)
{citations}

## Instructions
Return ONLY valid JSON — no preamble, no markdown, no code fences.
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
auto_exec_permitted is always false — do NOT include it.
"""

def zone3_full_rag(incident, kb_results):
    chain = ChatPromptTemplate.from_template(INCIDENT_ANALYSIS_PROMPT) \
            | ProviderRegistry.get("llm_primary")._llm \
            | JsonOutputParser()
    ctx   = build_context(incident, kb_results)
    return chain.invoke({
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
```

### 3.4 LangGraph Code Pattern — K8s Recycler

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

def request_approval(state):
    send_approval_notification(state["incident_id"], state["action"])
    return {**state, "approval_status": "pending"}

def execute_action(state):
    connector = KubernetesConnector.from_agent_config("agents/k8s_recycler.md")
    result    = connector.recycle_pod(
        state["action"]["target_namespace"],
        state["action"]["target_resource"])
    return {**state, "exec_result": result,
            "retry_count": state.get("retry_count", 0) + 1}

def verify_health(state):
    connector = KubernetesConnector.from_agent_config("agents/k8s_recycler.md")
    status    = connector.check_health(state["action"]["target_resource"])
    return {**state, "health_status": status}

def update_records(state):
    update_incident_db(state["incident_id"], state["exec_result"])
    update_kb_entry(state["incident_id"], state["exec_result"])
    return {**state, "terminal": True}

def handle_rejection(state):
    mark_manual_handling(state["incident_id"])
    return {**state, "terminal": True}

def escalate_failure(state):
    send_escalation(state["incident_id"], "K8s auto-heal failed after retry")
    return {**state, "terminal": True}

def route_approval(state):
    return "execute_action" if state["approval_status"] == "approved" \
           else "handle_rejection"

def route_health(state):
    if state["health_status"] == "healthy": return "update_records"
    if state.get("retry_count", 0) < 1:    return "execute_action"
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

# interrupt_before pauses graph — waits for human approval signal
app = graph.compile(checkpointer=MemorySaver(),
                    interrupt_before=["execute_action"])
```

### 3.5 Decision Flowchart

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

Every integration point is accessed through a stable interface. To swap any component, change one line in `ProviderRegistry.bootstrap()`. All business logic is unchanged.

### 4.1 Layer Diagram

```
+----------------------------------------------------------+
|                    BUSINESS LOGIC                        |
|  routing, RAG chain, handlers, guardrails, agents        |
+---------------------------+------------------------------+
                            | calls interfaces only
                            v
+----------------------------------------------------------+
|               ABSTRACTION INTERFACES                     |
|  IEmbeddingProvider    IVectorDB    ILLMProvider          |
|  ITicketingSystem      IActionConnector    INotifier     |
+---------------------------+------------------------------+
                            | concrete implementations at startup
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
    # Swap: BGE-M3 self-hosted / OpenAI text-embedding-3-large
    @abstractmethod
    def embed(self, text: str) -> list[float]:
        """Single text. Input type: SEARCH_DOCUMENT."""
        ...
    @abstractmethod
    def embed_batch(self, texts: list[str]) -> list[list[float]]:
        """Multiple texts. Auto-chunks to provider batch limit (96 for OCI)."""
        ...
    @abstractmethod
    def embed_for_search(self, query: str) -> list[float]:
        """Search query. Input type: SEARCH_QUERY — different vector space."""
        ...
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
    # MVP1: GrokLLM (grok-2-latest, OpenAI-compatible)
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
        """Called once at startup. All wiring here. One line to swap any provider."""

        # Embedding: OCI Gen AI. Swap -> replace OCIGenAIEmbedding with any IEmbeddingProvider
        cls.register("embedding",
            OCIGenAIEmbedding(
                compartment_id = config.oci_compartment_id,
                model_id       = "cohere.embed-english-v3.0",
                endpoint       = config.oci_gen_ai_endpoint,
                auth_type      = "instance_principal"))

        # Vector DB. Swap -> replace WeaviateVectorDB with any IVectorDB
        cls.register("vector_db",
            WeaviateVectorDB(url=config.weaviate_url,
                             api_key=config.weaviate_api_key))

        # LLM primary + secondary fallback. Swap -> replace GrokLLM with any ILLMProvider
        cls.register("llm_primary",
            GrokLLM(endpoint=config.grok_base_url,
                    api_key=config.grok_api_key, model=config.grok_model))
        cls.register("llm_secondary",
            GrokLLM(endpoint=config.grok_base_url,
                    api_key=config.grok_api_key, model=config.grok_fallback_model))

        cls.register("source_servicenow", ServiceNowAdapter(config.servicenow))
        cls.register("source_jira",       JiraAdapter(config.jira))
        cls.register("connector_kubernetes",
            KubernetesConnector.from_agent_config("agents/k8s_recycler.md"))
        cls.register("notifier_slack", SlackNotifier(config.slack_webhook))
        cls.register("notifier_email", EmailNotifier(config.smtp))
```

### 4.4 Data Transfer Objects

```python
@dataclass
class NormalizedIncident:
    incident_id: str;       external_id: str;       source_system: str
    title: str;             description: str;        severity: str
    category: str;          environment: str;        affected_services: list[str]
    logs: list[LogEntry];   tags: list[str];         metadata: dict
    created_at: datetime

@dataclass
class KBEntry:
    incident_id: str;       title: str;              root_cause: str
    resolution_summary: str; suggested_actions: list[dict]
    applied_actions: list[dict]; tags: list[str]
    severity: str;          category: str;           embedding_text: str
    handler_used: str;      manual_resolution: bool

@dataclass
class KBResult:
    kb_id: str;             incident_id: str;        title: str
    root_cause: str;        resolution_summary: str
    suggested_actions: list[dict];  similarity_score: float

@dataclass
class RelevanceCheckResult:
    matched: bool;          confidence: float;       reason: str
    kb_id: str;             similarity_score: float

@dataclass
class ActionRequest:
    action_id: str;         action_type: str;        target_resource: str
    target_namespace: str;  parameters: dict;        approved_by: str
    approved_at: datetime;  agent_config_file: str

@dataclass
class ActionResult:
    action_id: str; status: str; detail: str
    executed_at: datetime; rollback_cmd: str | None

@dataclass
class LLMResponse:
    root_cause: str;        impact_assessment: str;  suggested_actions: list[dict]
    confidence_score: float; citations_used: list[str]
    raw_text: str;          model_used: str;         latency_ms: int
```

---
## 5. Agent Configuration via MD Files

Every agent is driven by a Markdown file. Behavior, constraints, tools, and config are all in the MD file. Changing the MD changes agent behavior without code changes.

### 5.1 MD File Structure

```
---
name: <agent-name>
type: <langchain_chain | langgraph_agent | connector>
version: 1.0
enabled: true
---

## Description
## Trigger Conditions
## Tools Available
## Constraints
## Configuration
## Input Schema
## Output Schema
```

### 5.2 Agent Catalogue

| MD File | Type | Framework | Trigger |
|---|---|---|---|
| `agents/embedding_agent.md` | Chain | OCI SDK | Kafka: incidents.new |
| `agents/routing_engine.md` | Chain | Python | After KB search |
| `agents/zone1_known_handler.md` | Chain | LangChain | Score > 0.90 |
| `agents/zone2_relevance_check.md` | Chain | LangChain + Grok | Score 0.60–0.90 |
| `agents/zone3_rag_handler.md` | Chain | LangChain + Grok | Score < 0.60 |
| `agents/k8s_recycler.md` | LangGraph Agent | LangGraph | Human-approved action |
| `agents/kb_bulk_loader.md` | Chain | Python + OCI SDK | POST /kb/index/bulk |

### 5.3 agents/routing_engine.md

```markdown
---
name: routing_engine
type: langchain_chain
version: 1.0
enabled: true
---

## Description
Routes an incident to the correct zone based on the top KB similarity score.
Rule-based — no LLM call. Three zones: high confidence, uncertain, novel.

## Configuration
zone1_threshold: 0.90
zone2_lower: 0.60
zone2_upper: 0.90

## Routing Logic
score > zone1_threshold        -> Zone 1 (direct known handler)
zone2_lower <= score <= zone2_upper -> Zone 2 (LLM relevance check)
score < zone2_lower            -> Zone 3 (full RAG generation)
```

### 5.4 agents/zone2_relevance_check.md

```markdown
---
name: zone2_relevance_check
type: langchain_chain
version: 1.0
enabled: true
---

## Description
Performs a fast LLM relevance check for incidents in the uncertain zone
(similarity 0.60–0.90). Sends a short prompt to Grok asking: "Is this the same
root cause?" Returns matched: true|false with confidence and reason.

This is NOT a full analysis. It is a binary classification call.
Prompt is short (~300 tokens). Response is short (~100 tokens).
Cost is approximately 5% of a full RAG call.

If matched=true  -> forward to zone1_known_handler (use KB resolution)
If matched=false -> forward to zone3_rag_handler (generate from scratch)

## Constraints
- Must NOT generate recommendations — binary decision only
- Must include similarity_score in prompt context
- On LLM failure, route to zone3_rag_handler (safe fallback)

## Configuration
llm_temperature: 0.0
llm_max_tokens: 150
fallback_on_error: zone3
```

### 5.5 agents/k8s_recycler.md

```markdown
---
name: k8s_recycler
type: langgraph_agent
version: 1.0
enabled: true
---

## Description
MVP1 Kubernetes pod recycle agent. One scenario only: service1 calls service2,
service2 is down. After human approval, deletes pods of target deployment,
Kubernetes reschedules, health check performed, outcome stored.

Uses LangGraph for: human approval interrupt, retry logic, persistent audit.

## Constraints
- Must NEVER execute without approval_status == "approved"
- Must NOT recycle more than one deployment per incident
- Must perform health check after recycle
- Maximum 1 retry on health check failure
- Approval expires after ${APPROVAL_TIMEOUT_MINUTES} minutes
- Denied namespaces: kube-system, kube-public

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
request_approval
  -> [approved] -> execute_action -> verify_health
                                         -> [healthy]      -> update_records -> END
                                         -> [degraded]     -> execute_action (retry x1)
                                         -> [retry_failed] -> escalate -> END
  -> [rejected] -> handle_rejection -> END
```

### 5.6 Agent Config Loader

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
            val = re.sub(r"\$\{(\w+)\}",
                         lambda m: os.environ.get(m.group(1), ""), val)
            return _auto_cast(val)
        return default

    @property
    def name(self) -> str:  return self._fm.get("name", "unknown")
    @property
    def enabled(self) -> bool: return self._fm.get("enabled", True)
    @property
    def agent_type(self) -> str: return self._fm.get("type", "langchain_chain")

    def constraints(self) -> list:
        return [l.lstrip("- ").strip()
                for l in self._sections.get("constraints","").splitlines()
                if l.strip().startswith("-")]
```

---

## 6. Connector Architecture

### 6.1 Kubernetes Connector

```python
from kubernetes import client, config as kube_config

class KubernetesConnector(IActionConnector):

    @classmethod
    def from_agent_config(cls, md_path: str):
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
        return {"recycle_pod": self._recycle_pod,
                "scale_deployment": self._scale_deployment}[action.action_type](action)

    def _recycle_pod(self, action: ActionRequest) -> ActionResult:
        pods = self._v1.list_namespaced_pod(
            namespace=action.target_namespace,
            label_selector=f"app={action.target_resource}").items
        for pod in pods:
            self._v1.delete_namespaced_pod(
                name=pod.metadata.name, namespace=action.target_namespace,
                grace_period_seconds=self._cfg.get(
                    "pod_restart_grace_period_seconds", 30))
        return ActionResult(action.action_id, "success",
            f"{len(pods)} pods deleted in {action.target_namespace}/"
            f"{action.target_resource}. Kubernetes will reschedule.",
            datetime.utcnow(), None)

    def _scale_deployment(self, action: ActionRequest) -> ActionResult:
        replicas = action.parameters.get("replicas", 2)
        self._apps.patch_namespaced_deployment_scale(
            name=action.target_resource, namespace=action.target_namespace,
            body={"spec": {"replicas": replicas}})
        return ActionResult(action.action_id, "success",
            f"Scaled {action.target_resource} to {replicas} replicas",
            datetime.utcnow(),
            f"kubectl scale deploy/{action.target_resource}"
            f" --replicas=<prev> -n {action.target_namespace}")

    def verify(self, action: ActionRequest) -> HealthStatus:
        import time
        for _ in range(self._cfg.get("health_check_retries", 3)):
            time.sleep(self._cfg.get("health_check_interval_seconds", 10))
            pods = self._v1.list_namespaced_pod(
                namespace=action.target_namespace,
                label_selector=f"app={action.target_resource}").items
            if pods and all(p.status.phase == "Running" for p in pods):
                return HealthStatus(status="healthy",
                                    checked_at=datetime.utcnow())
        return HealthStatus(status="degraded", checked_at=datetime.utcnow())

    def _check_namespace(self, ns: str):
        denied  = self._cfg.get("denied_namespaces") or []
        allowed = self._cfg.get("allowed_namespaces") or []
        if ns in denied or (allowed and ns not in allowed):
            raise NamespaceDeniedError(
                f"Namespace '{ns}' blocked by k8s_recycler.md config")
```

### 6.2 OCI Gen AI Embedding Connector

```python
import oci
from oci.generative_ai_inference import GenerativeAiInferenceClient
from oci.generative_ai_inference.models import (
    EmbedTextDetails, OnDemandServingMode)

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
        """SEARCH_QUERY input type — different vector space than SEARCH_DOCUMENT."""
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

### 6.3 Grok LLM Connector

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
            base_url=endpoint, api_key=api_key, model=model,
            temperature=0.2, max_tokens=1500, timeout=30)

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

### 6.4 Source System Adapters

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
            affected_services = raw.get("u_affected_services","").split(","),
            logs              = self._extract_logs(raw.get("work_notes","")),
            tags              = raw.get("u_tags","").split(","),
            metadata          = {
                "source_url": f"{self._base_url}/incident.do?sys_id={raw['sys_id']}",
                "custom_fields": raw},
            created_at        = datetime.utcnow())

    def write_back(self, incident_id: str, status: str,
                   notes: str) -> bool:
        incident = get_incident(incident_id)
        resp = self._sn_client.patch(
            f"/api/now/table/incident/{incident['metadata']['sys_id']}",
            json={"state": self._map_status(status),
                  "close_notes": notes,
                  "u_ims_incident_id": incident_id})
        return resp.status_code == 200

    def source_system_name(self) -> str: return "servicenow"


class JiraAdapter(ITicketingSystem):

    def normalize(self, raw: dict) -> NormalizedIncident:
        f = raw["fields"]
        priority_map = {"Highest": "P1", "High": "P2",
                        "Medium": "P3",  "Low": "P4"}
        return NormalizedIncident(
            incident_id       = f"ims-{generate_id()}",
            external_id       = raw["key"],
            source_system     = "jira",
            title             = f["summary"],
            description       = f.get("description", ""),
            severity          = priority_map.get(
                                    f["priority"]["name"], "P3"),
            category          = self._map_issue_type(
                                    f["issuetype"]["name"]),
            environment       = f.get("environment", "production"),
            affected_services = self._extract_services(f),
            logs              = self._extract_logs(f),
            tags              = f.get("labels", []),
            metadata          = {
                "source_url": f"{self._base_url}/browse/{raw['key']}",
                "custom_fields": f},
            created_at        = datetime.utcnow())

    def write_back(self, incident_id: str, status: str,
                   notes: str) -> bool:
        incident = get_incident(incident_id)
        key = incident["external_id"]
        tid = self._get_transition_id(key, "Done")
        self._jira_client.post(
            f"/rest/api/3/issue/{key}/transitions",
            json={"transition": {"id": tid}})
        self._jira_client.post(
            f"/rest/api/3/issue/{key}/comment",
            json={"body": {"type": "doc", "content": [
                {"type": "paragraph", "content": [
                    {"type": "text",
                     "text": f"[IMS] {notes}"}]}]}})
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
| 3 | PUT | `/api/v1/incidents/{id}` | Ingestion | Update existing incident |
| 4 | GET | `/api/v1/incidents/{id}` | Ingestion | Full incident with analysis and audit |
| 5 | POST | `/api/v1/store` | Storage | Persist raw incident to MongoDB |
| 6 | PUT | `/api/v1/store/{id}` | Storage | Update MongoDB record |
| 7 | POST | `/api/v1/embeddings/{id}` | Embedding | Generate via OCI Gen AI |
| 8 | POST | `/api/v1/kb/entries` | Vector DB | Store single KB entry in Weaviate |
| 9 | PUT | `/api/v1/kb/entries/{id}` | Vector DB | Update Weaviate KB entry |
| 10 | POST | `/api/v1/kb/entries/search` | Vector DB | Hybrid search — returns scores |
| 11 | POST | `/api/v1/kb/index/bulk` | Historical Load | Bulk index historical incidents |
| 12 | POST | `/api/v1/kb/index/reindex` | Historical Load | Full reindex from MongoDB |
| 13 | GET | `/api/v1/kb/index/status` | Historical Load | KB coverage and health |
| 14 | POST | `/api/v1/analyzer/relevance` | LLM Inference | Zone 2 relevance check |
| 15 | POST | `/api/v1/analyzer/primary` | LLM Inference | Zone 3 Grok RAG |
| 16 | POST | `/api/v1/analyzer/secondary` | LLM Inference | Fallback Grok |
| 17 | POST | `/api/v1/agents/orchestrator/incidents` | Auto-Healer | Full orchestrator (Phase 2) |
| 18 | POST | `/api/v1/agents/http` | Auto-Healer | K8s HTTP agent — execute (MVP1) |
| 19 | POST | `/api/v1/incidents/notifications` | Notifications | Create notification |
| 20 | PUT | `/api/v1/incidents/notifications/{id}` | Notifications | Acknowledge or action |
| 21 | GET | `/api/v1/incidents/notifications/{id}` | Notifications | Retrieve notification |
| 22 | POST | `/api/v1/incidents/{id}/sync` | Write-Back | Sync resolution to source |

---

### 7.2 Facade Endpoint

#### POST `/api/v1/incidents/analyze`

MVP1 combined synchronous endpoint. Internally chains: normalize -> store -> embed -> search -> zone-route -> handle -> guardrails -> respond.

**Request:**
```json
{
  "source_system": "servicenow",
  "external_id": "INC0012345",
  "title": "Database connection pool exhausted in payment-service",
  "description": "Production payment service failing with JDBC timeout. Users unable to checkout.",
  "severity": "P1",
  "category": "infrastructure",
  "sub_category": "database",
  "environment": "production",
  "affected_services": ["payment-service", "order-service"],
  "affected_region": "ap-mumbai-1",
  "tags": ["database", "connection-pool", "p1"],
  "metadata": {
    "source_url": "https://company.servicenow.com/incident.do?sys_id=abc123",
    "source_created_at": "2026-05-21T09:00:00Z"
  },
  "logs": [
    {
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

**Response `200 OK` — Zone 1 (score > 0.90):**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "zone": 1,
  "routing_decision": "known_issue_direct",
  "top_kb_similarity": 0.94,
  "zone_thresholds": { "zone1_min": 0.90, "zone2_range": "0.60-0.90", "zone3_max": 0.60 },
  "handler": "zone1_known_handler",
  "llm_called": false,
  "recommendations": [
    {
      "rank": 1,
      "action_type": "recycle_pod",
      "target_resource": "payment-service",
      "target_namespace": "production",
      "parameters": {},
      "confidence": 0.94,
      "rationale": "Identical issue INC0009876 resolved via pod recycle (similarity: 0.94). Same root cause: HikariCP pool exhaustion under traffic spike.",
      "source_kb_id": "kb-uuid-001",
      "auto_exec_permitted": false
    },
    {
      "rank": 2,
      "action_type": "scale_deployment",
      "target_resource": "payment-service",
      "target_namespace": "production",
      "parameters": { "replicas": 5 },
      "confidence": 0.91,
      "rationale": "Scale up post-recycle to handle traffic volume.",
      "source_kb_id": "kb-uuid-001",
      "auto_exec_permitted": false
    }
  ],
  "guardrail_passed": true,
  "guardrail_warnings": [],
  "requires_human_approval": true,
  "kb_entry_id": "kb-uuid-009",
  "processing_ms": 387
}
```

**Response `200 OK` — Zone 2 (score 0.60–0.90, relevance matched):**
```json
{
  "incident_id": "ims-20260521-b4g0d",
  "zone": 2,
  "routing_decision": "uncertain_matched",
  "top_kb_similarity": 0.78,
  "relevance_check": {
    "matched": true,
    "confidence": 0.84,
    "reason": "Both incidents involve JDBC connection pool exhaustion in payment-service. Same root cause despite different error timestamp pattern."
  },
  "handler": "zone1_known_handler",
  "llm_called": true,
  "llm_call_type": "relevance_check_only",
  "recommendations": [ "...same structure as Zone 1..." ],
  "guardrail_passed": true,
  "requires_human_approval": true,
  "processing_ms": 1240
}
```

**Response `200 OK` — Zone 2 (score 0.60–0.90, relevance not matched):**
```json
{
  "incident_id": "ims-20260521-c5h1e",
  "zone": 2,
  "routing_decision": "uncertain_escalated_to_rag",
  "top_kb_similarity": 0.73,
  "relevance_check": {
    "matched": false,
    "confidence": 0.91,
    "reason": "Similar vector score but different root cause. KB entry describes Redis exhaustion; this incident is JDBC pool. Different remediation required."
  },
  "handler": "zone3_rag_handler",
  "llm_called": true,
  "llm_call_type": "full_rag_generation",
  "recommendations": [ "...min 3 ranked recommendations from RAG..." ],
  "guardrail_passed": true,
  "requires_human_approval": true,
  "processing_ms": 2890
}
```

**Response `200 OK` — Zone 3 (score < 0.60):**
```json
{
  "incident_id": "ims-20260521-d6i2f",
  "zone": 3,
  "routing_decision": "novel_incident",
  "top_kb_similarity": 0.41,
  "handler": "zone3_rag_handler",
  "llm_called": true,
  "llm_call_type": "full_rag_generation",
  "recommendations": [
    {
      "rank": 1,
      "action_type": "restart_deployment",
      "target_resource": "order-processing-service",
      "target_namespace": "production",
      "parameters": {},
      "rationale": "Memory OOM kill — restart for immediate relief. Not a permanent fix.",
      "confidence": 0.84,
      "auto_exec_permitted": false
    },
    {
      "rank": 2,
      "action_type": "scale_deployment",
      "target_resource": "order-processing-service",
      "target_namespace": "production",
      "parameters": { "replicas": 4 },
      "rationale": "Distribute batch load across more pods to reduce per-pod memory pressure.",
      "confidence": 0.71,
      "auto_exec_permitted": false
    },
    {
      "rank": 3,
      "action_type": "investigate",
      "target_resource": "order-processing-service",
      "parameters": { "check": "unclosed batch cursors in finally blocks" },
      "rationale": "Probable root cause from partial KB match: cursor leak pattern in batch jobs.",
      "confidence": 0.68,
      "auto_exec_permitted": false
    }
  ],
  "guardrail_passed": true,
  "requires_human_approval": true,
  "processing_ms": 3120
}
```

---

### 7.3 Ingestion APIs

#### POST `/api/v1/incidents`

**Request:** Same schema as facade endpoint.

**Response `201 Created`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "status": "received",
  "created_at": "2026-05-21T09:12:00Z",
  "message": "Incident queued for processing"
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

**Request:**
```json
{
  "batch_id": "batch-20260521-001",
  "incidents": [
    { "source_system": "servicenow", "external_id": "INC0012345", "title": "DB pool exhausted", "severity": "P1", "category": "infrastructure" },
    { "source_system": "jira", "external_id": "OPS-4567", "title": "Payment 503 errors", "severity": "P2", "category": "application" }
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
    { "index": 12, "external_id": "INC0012356", "reason": "Missing required field: severity" },
    { "index": 33, "external_id": "INC0012377", "reason": "Duplicate: external_id already exists" }
  ]
}
```

---

#### PUT `/api/v1/incidents/{incident_id}`

**Request:**
```json
{
  "status": "in_progress",
  "assignee": "sre-team",
  "resolution_notes": "Investigating connection pool settings",
  "updated_by": "engineer@company.com"
}
```

**Response `200 OK`:**
```json
{ "incident_id": "ims-20260521-a3f9c", "status": "in_progress", "updated_at": "2026-05-21T09:20:00Z" }
```

---

#### GET `/api/v1/incidents/{incident_id}`

**Response `200 OK`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "external_id": "INC0012345",
  "source_system": "servicenow",
  "title": "Database connection pool exhausted in payment-service",
  "severity": "P1",
  "status": "resolved",
  "zone": 1,
  "routing_decision": "known_issue_direct",
  "top_kb_similarity": 0.94,
  "handler_used": "zone1_known_handler",
  "llm_called": false,
  "affected_services": ["payment-service", "order-service"],
  "analysis": {
    "root_cause": "HikariCP pool size 10 insufficient for 3x traffic spike",
    "confidence_score": 0.94,
    "suggested_actions": [ { "rank": 1, "action_type": "recycle_pod", "auto_exec_permitted": false } ],
    "citations": ["kb-uuid-001"],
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
      "health_status": "healthy"
    }
  ],
  "audit_trail": [
    { "timestamp": "2026-05-21T09:12:00Z", "action": "created", "performed_by": "ingestion-service" },
    { "timestamp": "2026-05-21T09:12:07Z", "action": "routed", "performed_by": "routing-engine", "details": "Zone 1 (score=0.94)" },
    { "timestamp": "2026-05-21T09:15:00Z", "action": "approved", "performed_by": "sre-lead@company.com" },
    { "timestamp": "2026-05-21T09:15:45Z", "action": "executed", "performed_by": "k8s-recycler-agent" }
  ],
  "resolved_at": "2026-05-21T09:16:00Z"
}
```

---

### 7.4 Storage APIs

#### POST `/api/v1/store`

**Request:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "raw_payload": {},
  "normalized_incident": {},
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

**Request:**
```json
{
  "status": "analyzing",
  "zone": 2,
  "top_kb_similarity": 0.78,
  "analysis": { "root_cause": "...", "confidence_score": 0.84 },
  "updated_by": "routing-engine"
}
```

**Response `200 OK`:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "updated_at": "2026-05-21T09:12:30Z",
  "fields_updated": ["status", "zone", "top_kb_similarity", "analysis"]
}
```

---

### 7.5 Embedding API

#### POST `/api/v1/embeddings/{incident_id}`

Reads incident from MongoDB, builds embedding text, calls OCI Gen AI Cohere Embed v3 API with SEARCH_DOCUMENT input type.

**Request:** _(optional)_
```json
{ "force_regenerate": false }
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
  "token_count_estimate": 87,
  "generated_at": "2026-05-21T09:12:05Z",
  "latency_ms": 234
}
```

---

### 7.6 Knowledge Base APIs

#### POST `/api/v1/kb/entries`

**Request:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "vector": [0.021, -0.134, 0.089, "...1024 values..."],
  "entry": {
    "title": "DB connection pool exhausted - payment-service",
    "root_cause": "HikariCP pool size 10 insufficient for traffic spike",
    "resolution_summary": "Pod recycle + scale-up resolved the issue in 4 minutes",
    "suggested_actions": [
      { "action_type": "recycle_pod", "target_resource": "payment-service" },
      { "action_type": "scale_deployment", "parameters": { "replicas": 5 } }
    ],
    "applied_actions": [ { "action_type": "recycle_pod", "status": "success" } ],
    "severity": "P1",
    "category": "infrastructure",
    "tags": ["database", "connection-pool"],
    "handler_used": "zone1_known_handler",
    "manual_resolution": false,
    "embedding_model": "cohere.embed-english-v3.0",
    "confidence_score": 0.94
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

**Request:**
```json
{
  "resolution_summary": "Pod recycle resolved connection pool exhaustion within 60 seconds",
  "applied_actions": [ { "action_type": "recycle_pod", "status": "success", "detail": "3 pods recycled" } ],
  "resolved_at": "2026-05-21T09:16:00Z",
  "confidence_score": 0.94
}
```

**Response `200 OK`:**
```json
{ "kb_id": "weaviate-uuid-abc123", "updated_at": "2026-05-21T09:16:10Z" }
```

---

#### POST `/api/v1/kb/entries/search`

Returns top-K results with similarity scores and distance. The routing engine uses `top_score` and `zone_decision` from this response.

**Request:**
```json
{
  "query_vector": [0.021, -0.134, 0.089, "...1024 values (SEARCH_QUERY type)..."],
  "top_k": 5,
  "filters": { "category": "infrastructure", "severity": "P1" },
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
      "root_cause": "HikariCP pool size 10 insufficient during Black Friday traffic (3x baseline)",
      "resolution_summary": "Recycled pods + scaled to 5 replicas. Resolved in 4 min.",
      "suggested_actions": [
        { "action_type": "recycle_pod", "target_resource": "payment-service" },
        { "action_type": "scale_deployment", "parameters": { "replicas": 5 } }
      ],
      "similarity_score": 0.9399,
      "distance": 0.0601,
      "certainty": 0.9700
    },
    {
      "kb_id": "weaviate-uuid-003",
      "incident_id": "ims-20260315-b3c4d",
      "title": "JDBC timeout in checkout-service during campaign",
      "root_cause": "Max pool size reached during campaign traffic spike",
      "resolution_summary": "Increased max-pool-size via configmap. Rolled deployment.",
      "suggested_actions": [
        { "action_type": "update_configmap", "parameters": { "max_pool_size": 25 } },
        { "action_type": "restart_deployment", "target_resource": "checkout-service" }
      ],
      "similarity_score": 0.8100,
      "distance": 0.1900,
      "certainty": 0.9050
    },
    {
      "kb_id": "weaviate-uuid-007",
      "incident_id": "ims-20260410-c5d6e",
      "title": "Payment gateway timeout after DB maintenance restart",
      "root_cause": "Connection pool not re-initialised after planned restart",
      "resolution_summary": "Restarted payment-service pods to force pool re-init.",
      "suggested_actions": [ { "action_type": "restart_deployment", "target_resource": "payment-service" } ],
      "similarity_score": 0.7350,
      "distance": 0.2650,
      "certainty": 0.8675
    },
    {
      "kb_id": "weaviate-uuid-012",
      "incident_id": "ims-20260201-d7e8f",
      "title": "Redis connection exhaustion in session-service",
      "root_cause": "Redis max connections exceeded during peak load",
      "resolution_summary": "Scaled session-service + increased Redis maxclients to 500.",
      "suggested_actions": [ { "action_type": "scale_deployment", "target_resource": "session-service" } ],
      "similarity_score": 0.6200,
      "distance": 0.3800,
      "certainty": 0.8100
    },
    {
      "kb_id": "weaviate-uuid-019",
      "incident_id": "ims-20260102-e9f0a",
      "title": "Order service OOM kill — memory pressure",
      "root_cause": "Uncapped JVM heap on order-service pods",
      "resolution_summary": "Set JVM heap limits. Pod recycle for immediate relief.",
      "suggested_actions": [ { "action_type": "recycle_pod", "target_resource": "order-service" } ],
      "similarity_score": 0.5050,
      "distance": 0.4950,
      "certainty": 0.7525
    }
  ],
  "top_score": 0.9399,
  "zone_decision": "zone1",
  "zone_thresholds": { "zone1_min": 0.90, "zone2_lower": 0.60, "zone2_upper": 0.90 },
  "search_latency_ms": 87,
  "hybrid_alpha_used": 0.75
}
```

**How scores map to zones:**
```
result[0]: score=0.9399 -> ZONE 1 (> 0.90) -> direct known handler, no LLM
result[1]: score=0.8100 -> ZONE 2 (0.60-0.90) -> LLM relevance check
result[2]: score=0.7350 -> ZONE 2 (0.60-0.90) -> LLM relevance check
result[3]: score=0.6200 -> ZONE 2 (0.60-0.90) -> LLM relevance check
result[4]: score=0.5050 -> ZONE 3 (< 0.60) -> full RAG generation
```

---

### 7.7 Historical Data Load APIs

#### POST `/api/v1/kb/index/bulk`

**Request:**
```json
{
  "batch_id": "historical-load-2026-05-21",
  "source_system": "servicenow",
  "overwrite": false,
  "incidents": [
    {
      "external_id": "INC0009876",
      "title": "DB connection pool exhausted - payment-service - Jan 2026",
      "description": "JDBC pool exhausted during Black Friday traffic spike",
      "severity": "P1",
      "category": "infrastructure",
      "environment": "production",
      "affected_services": ["payment-service"],
      "tags": ["database", "connection-pool", "black-friday"],
      "root_cause": "HikariCP pool size 10 insufficient for 3x normal traffic",
      "resolution_summary": "Recycled pods + scaled to 5 replicas. Resolved in 4 minutes.",
      "applied_actions": [
        { "action_type": "recycle_pod", "target_resource": "payment-service", "status": "success" },
        { "action_type": "scale_deployment", "parameters": { "replicas": 5 }, "status": "success" }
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

---

#### POST `/api/v1/kb/index/reindex`

**Request:**
```json
{
  "mode": "full",
  "filters": { "status": ["resolved", "closed"] },
  "overwrite": true,
  "dry_run": false
}
```

**Response `202 Accepted`:**
```json
{
  "job_id": "reindex-job-20260521-001",
  "estimated_records": 3420,
  "status": "running",
  "started_at": "2026-05-21T10:00:00Z",
  "poll_url": "/api/v1/kb/index/status?job_id=reindex-job-20260521-001"
}
```

---

#### GET `/api/v1/kb/index/status`

**Response `200 OK`:**
```json
{
  "kb_class": "IncidentKB",
  "total_entries": 3420,
  "entries_by_source": { "servicenow": 2100, "jira": 1200, "custom": 120 },
  "entries_by_category": { "infrastructure": 1450, "application": 980, "database": 620, "network": 370 },
  "entries_by_severity": { "P1": 430, "P2": 890, "P3": 1560, "P4": 540 },
  "last_indexed_at": "2026-05-21T09:30:00Z",
  "embedding_model": "cohere.embed-english-v3.0",
  "index_health": "healthy",
  "vector_dimensions": 1024
}
```

---

### 7.8 LLM Inference APIs

#### POST `/api/v1/analyzer/relevance`

Zone 2 only. Short binary LLM call. Is this the same root cause?

**Request:**
```json
{
  "incident_id": "ims-20260521-b4g0d",
  "incident": {
    "title": "JDBC timeout on payment-service",
    "description": "Payment service failing with connection timeout",
    "error_logs": ["HikariPool - Connection not available after 30000ms"]
  },
  "kb_candidate": {
    "kb_id": "weaviate-uuid-003",
    "title": "JDBC timeout in checkout-service during campaign",
    "root_cause": "Max pool size reached during campaign traffic spike",
    "resolution_summary": "Increased max-pool-size via configmap"
  },
  "similarity_score": 0.78
}
```

**Response `200 OK`:**
```json
{
  "incident_id": "ims-20260521-b4g0d",
  "matched": false,
  "confidence": 0.88,
  "reason": "Both involve JDBC pool exhaustion but target different services (payment-service vs checkout-service) with different root cause specifics. Resolution steps differ. Routing to full RAG generation.",
  "routing_decision": "escalate_to_zone3",
  "model_used": "grok-2-latest",
  "latency_ms": 410
}
```

---

#### POST `/api/v1/analyzer/primary`

Zone 3 full RAG. Not called for Zone 1. Called for Zone 3 directly, or Zone 2 when relevance check returns matched=false.

**Request:**
```json
{
  "incident_id": "ims-20260521-d6i2f",
  "context": {
    "incident": {
      "incident_id": "ims-20260521-d6i2f",
      "title": "Novel memory OOM in order-processing-service",
      "severity": "P2",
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
        "similarity": 0.54
      }
    ]
  },
  "parameters": { "temperature": 0.2, "max_tokens": 1500 }
}
```

**Response `200 OK`:**
```json
{
  "incident_id": "ims-20260521-d6i2f",
  "analysis": {
    "root_cause": "Memory leak in order-processing-service — unclosed batch cursors accumulating across nightly batch runs",
    "impact_assessment": "Nightly batch orders failing. ~4000 orders queued and delayed.",
    "suggested_actions": [
      { "rank": 1, "action_type": "restart_deployment", "target_resource": "order-processing-service", "target_namespace": "production", "parameters": {}, "rationale": "Immediate heap relief. Not a permanent fix.", "confidence": 0.84, "auto_exec_permitted": false },
      { "rank": 2, "action_type": "scale_deployment", "target_resource": "order-processing-service", "target_namespace": "production", "parameters": { "replicas": 4 }, "rationale": "Distribute batch load to reduce per-pod memory.", "confidence": 0.71, "auto_exec_permitted": false },
      { "rank": 3, "action_type": "investigate", "target_resource": "order-processing-service", "parameters": { "check": "cursor closure in batch finally blocks" }, "rationale": "Root cause fix from KB citation March 2026.", "confidence": 0.68, "auto_exec_permitted": false }
    ],
    "confidence_score": 0.76,
    "citations_used": ["kb-uuid-002"]
  },
  "model_used": "grok-2-latest",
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

Fallback Grok endpoint. Same request and response schema as primary. Called automatically by Zone 3 handler when primary fails.

---

### 7.9 Auto-Healer APIs

#### POST `/api/v1/agents/orchestrator/incidents`

Phase 2 only. Not active in MVP1.

**Request:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "suggested_actions": [
    { "action_id": "act-001", "action_type": "recycle_pod", "target_resource": "payment-service", "target_namespace": "production", "priority": 1 }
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
  "approval_expires_at": "2026-05-21T09:42:00Z"
}
```

---

#### POST `/api/v1/agents/http`

MVP1 K8s action execution — after human approval.

**Request:**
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
  "status": "executed",
  "result": "success",
  "detail": "3 pods deleted in production/payment-service. All Running within 45 seconds.",
  "health_status": "healthy",
  "executed_at": "2026-05-21T09:15:45Z",
  "health_checked_at": "2026-05-21T09:16:20Z"
}
```

**Response `403 Forbidden`:**
```json
{
  "error": "namespace_denied",
  "message": "Namespace 'kube-system' not permitted by k8s_recycler.md",
  "allowed_namespaces": ["production", "staging"]
}
```

---

### 7.10 Notification APIs

#### POST `/api/v1/incidents/notifications`

**Request:**
```json
{
  "incident_id": "ims-20260521-a3f9c",
  "type": "approval_required",
  "channel": "slack",
  "priority": "high",
  "message": "P1 Incident: recycle_pod on payment-service in production requires your approval",
  "action_payload": { "action_id": "act-001", "action_type": "recycle_pod", "target_resource": "payment-service" },
  "recipients": ["sre-lead@company.com"],
  "expires_in_minutes": 30
}
```

**Response `201 Created`:**
```json
{
  "notification_id": "notif-20260521-00123",
  "status": "sent",
  "expires_at": "2026-05-21T09:42:00Z",
  "created_at": "2026-05-21T09:12:00Z"
}
```

---

#### PUT `/api/v1/incidents/notifications/{notification_id}`

**Request:**
```json
{
  "action": "approved",
  "acknowledged_by": "sre-lead@company.com",
  "comment": "Confirmed safe to execute"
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

**Response `200 OK`:**
```json
{
  "notification_id": "notif-20260521-00123",
  "incident_id": "ims-20260521-a3f9c",
  "type": "approval_required",
  "channel": "slack",
  "status": "actioned",
  "action_payload": { "action_id": "act-001", "action_type": "recycle_pod" },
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

**Request:** _(optional overrides)_
```json
{ "force": false, "override_status": null, "override_notes": null }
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

**Response `502 Bad Gateway`:**
```json
{
  "error": "source_system_unreachable",
  "message": "ServiceNow returned 503. Sync queued for retry.",
  "retry_scheduled_at": "2026-05-21T09:21:00Z"
}
```

---
## 8. Non-Functional Requirements

### 8.1 NFR Table

| Category | Requirement | Target |
|---|---|---|
| Availability | System uptime | 99.5% |
| Latency | Facade endpoint Zone 1 (p95) | < 500ms (no LLM) |
| Latency | Facade endpoint Zone 2 (p95) | < 1.5s (short LLM) |
| Latency | Facade endpoint Zone 3 (p95) | < 3.5s (full RAG) |
| Latency | KB search alone (p95) | < 300ms |
| Latency | Bulk ingestion 50 records (p95) | < 10s |
| Embedding | OCI Gen AI shared API | Zero dedicated hosting cost |
| Abstraction | All services behind interfaces | Plug-and-play component swap |
| Configurability | Zone thresholds configurable | No code change required |
| Security | API authentication | JWT / API key on all endpoints |
| Audit | All state changes logged | Full immutable audit trail in MongoDB |

### 8.2 Feature Flags (UI Configurable)

All flags in MongoDB `system_config`. Editable from Configuration panel. Changes take effect immediately without redeployment.

| Flag | Default | Description |
|---|---|---|
| `human_loop_enabled` | `true` | Require approval before any action. MVP1: always true. |
| `auto_heal_enabled` | `false` | Full auto-healer. Phase 2 only. |
| `zone1_threshold` | `0.90` | Zone 1 minimum similarity score (high confidence match) |
| `zone2_lower` | `0.60` | Zone 2 lower boundary (below = Zone 3) |
| `zone2_upper` | `0.90` | Zone 2 upper boundary (above = Zone 1) |
| `kb_search_top_k` | `5` | Number of KB results per search |
| `primary_llm_enabled` | `true` | Use primary Grok endpoint |
| `fallback_to_secondary` | `true` | Fall back to secondary on primary failure |
| `approval_timeout_minutes` | `30` | Auto-expire unanswered approvals |
| `rai_min_confidence` | `0.50` | Minimum confidence before guardrail warning |

---

## 9. End-to-End Workflow

### 9.1 MVP1 Happy Path — Three-Zone Routing

```
Step 01: Incident Pushed
         POST /api/v1/incidents/analyze  (facade, synchronous)
         OR   POST /api/v1/incidents     (async via Kafka)
              |
              v
Step 02: Normalize via Source Adapter
         ITicketingSystem.normalize(raw_payload) -> NormalizedIncident
              |
              v
Step 03: Store Raw Incident
         POST /api/v1/store -> MongoDB (status: "received")
         Raw JSON stored as-is. IMS metadata added.
              |
              v
Step 04: Generate Embedding
         POST /api/v1/embeddings/{incident_id}
         build_embedding_text() -> OCI Gen AI API (SEARCH_DOCUMENT, 1024-dim)
         Cohere BPE tokenizer runs server-side. Max 512 tokens. Truncate END.
              |
              v
Step 05: Search Knowledge Base
         POST /api/v1/kb/entries/search
         embed_for_search() -> SEARCH_QUERY vector (different space)
         Weaviate hybrid search: 75% vector + 25% BM25 keyword
         Returns top-5 with similarity_score + distance + certainty
              |
              v
Step 06: Three-Zone Routing Decision
         +----------------------------------------------+
         |  top_score > 0.90  -> ZONE 1               |
         |    Direct to zone1_known_handler             |
         |    No LLM call. < 500ms total.              |
         |                                              |
         |  0.60 <= score <= 0.90 -> ZONE 2            |
         |    POST /api/v1/analyzer/relevance           |
         |    Short Grok call: "same root cause?"       |
         |    matched=true  -> zone1_known_handler      |
         |    matched=false -> zone3_rag_handler        |
         |                                              |
         |  top_score < 0.60 -> ZONE 3                 |
         |    Direct to zone3_rag_handler               |
         |    Full RAG generation                       |
         +----------------------------------------------+
              |
         +----+-------------------------------+
         |                                   |
    [KNOWN PATH]                      [RAG PATH]
    (Zone 1 or matched Zone 2)        (Zone 3 or unmatched Zone 2)
         |                                   |
         v                                   v
Step 06a: zone1_known_handler         Step 06b: zone3_rag_handler
  Retrieve resolution from KB           LangChain RAG chain
  Format actions from KB entry          Context: incident + citations
  No LLM call                           POST /api/v1/analyzer/primary
  Fast + zero token cost                Grok LLM -> JSON response
                                        Min 3 ranked recommendations
              |                                   |
              +-------------------+---------------+
                                  |
                                  v
Step 07: RAI Guardrails
         confidence_score >= 0.50
         at least 1 recommendation
         auto_exec_permitted = false enforced
              |
              v
Step 08: Store Analysis
         PUT  /api/v1/store/{id}     (MongoDB: analysis, zone, routing_decision)
         POST /api/v1/kb/entries     (Weaviate: initial KB entry)
              |
              v
Step 09: Return to Caller / Dashboard
         API response includes: zone, routing_decision, recommendations,
         llm_called, confidence, citations
              |
              v
Step 10: Human Review
         Engineer sees recommendations in Approval Queue
         +-----------------------------------------------+
         | Accept -> Step 11 (K8s agent MVP1)            |
         | Reject -> MANUAL_HANDLING (terminal, no loop) |
         +-----------------------------------------------+
              |  [Accepted]
              v
Step 11: K8s Pod Recycle (MVP1 — one scenario only)
         POST /api/v1/agents/http
         LangGraph k8s_recycler:
           execute -> wait 30s -> verify health
           If degraded: retry once
           If still degraded: escalate
              |
              v
Step 12: Update + Write-Back
         PUT  /api/v1/store/{id}          (status: resolved)
         PUT  /api/v1/kb/entries/{kb_id}  (KB updated with outcome)
         POST /api/v1/incidents/{id}/sync  (source system write-back)
              |
              v
Step 13: Notifications + Dashboard
         POST /api/v1/incidents/notifications  (incident_resolved)
         Dashboard reflects full lifecycle. Audit trail complete.
```

### 9.2 Manual Handling Terminal Path

```
Engineer rejects ALL recommendations
         |
         v
incident.status -> "manual_handling"

Audit entry:
{ "action": "rejected_to_manual", "performed_by": "engineer@...",
  "details": "AI recommendations rejected. AI loop disabled for this ticket." }
         |
         v
Engineer resolves manually and marks complete via PUT /api/v1/incidents/{id}
         |
         v
KB updated: manual_resolution: true, handler_used: "manual"
         |
         v
POST /api/v1/incidents/{id}/sync -> source write-back
```

### 9.3 Kafka Topic Map

| Topic | Producer | Consumer | Payload |
|---|---|---|---|
| `incidents.raw` | Ingestion | Storage | Full raw incident |
| `incidents.new` | Ingestion | Embedding | incident_id + metadata |
| `embeddings.ready` | Embedding | Vector DB | incident_id + 1024-dim vector |
| `kb.searched` | Vector DB | Routing Engine | incident + KB results + top_score + zone_decision |
| `analysis.complete` | Handler (any zone) | Storage + K8s Agent | analysis + zone + actions |
| `approval.requested` | K8s Agent | Notification | action payload + approver group |
| `approval.granted` | Notification | K8s Agent | approval + approver + timestamp |
| `action.complete` | K8s Agent | Storage + Vector DB | action result + health status |
| `notifications.dispatch` | Notification | Dashboard / Slack / Email | notification payload |

---
## 10. Database Design — MongoDB

### 10.1 Collections Overview

```mermaid
erDiagram
    incidents {
        ObjectId  _id               PK
        string    incident_id       UK  "IMS internal ID"
        string    external_id           "Source ticket ID"
        string    source_system         "servicenow | jira | custom"
        string    batch_id              "Bulk import batch"
        string    title
        string    description
        string    severity              "P1 | P2 | P3 | P4"
        string    category              "infrastructure | application | ..."
        string    environment           "production | staging | dev"
        string    status                "received | analyzing | resolved | ..."
        int       zone                  "1 | 2 | 3"
        string    routing_decision      "known_issue_direct | uncertain_matched | ..."
        float     top_kb_similarity     "0.0 - 1.0"
        string    handler_used          "zone1 | zone2 | zone3"
        boolean   llm_called
        string    llm_call_type         "relevance_check | full_rag | null"
        boolean   manual_handling
        array     affected_services
        array     tags
        object    metadata              "source_url, custom_fields"
        array     logs                  "log_id, level, message, host"
        object    analysis              "root_cause, confidence, actions"
        array     auto_heal_actions     "action_id, type, status, approved_by"
        array     audit_trail           "action, performed_by, details"
        string    resolution_notes
        string    kb_entry_id           "Weaviate UUID"
        datetime  resolved_at
        datetime  created_at
        datetime  updated_at
    }

    notifications {
        ObjectId  _id               PK
        string    notification_id   UK
        string    incident_id       FK
        string    type                  "approval_required | resolved | escalation | ..."
        string    channel               "slack | email | dashboard"
        string    priority              "high | medium | low"
        string    status                "sent | acknowledged | actioned | expired"
        string    message
        object    action_payload        "action_id, action_type, target"
        array     recipients
        string    acknowledged_by
        string    action_taken          "approved | rejected"
        datetime  expires_at
        datetime  acknowledged_at
        datetime  created_at
    }

    system_config {
        ObjectId  _id            PK
        string    key            UK  "zone1_threshold | zone2_lower | ..."
        string    value              "Stored as string"
        string    value_type         "float | boolean | integer | string"
        string    description
        string    updated_by
        datetime  updated_at
    }

    audit_log {
        ObjectId  _id            PK
        string    incident_id    FK
        string    action             "created | routed | approved | executed | synced | ..."
        string    performed_by       "service name or user email"
        string    details
        object    before_state       "Optional snapshot"
        object    after_state        "Optional snapshot"
        datetime  timestamp
    }

    kb_references {
        ObjectId  _id            PK
        string    incident_id    FK
        string    kb_id              "Weaviate UUID"
        float     similarity_score
        float     distance
        int       zone_at_search     "Zone decision when this KB entry was searched"
        boolean   used_for_routing   "Was this the top result?"
        datetime  searched_at
    }

    incidents ||--o{ notifications  : "triggers"
    incidents ||--o{ audit_log      : "logged in"
    incidents ||--o{ kb_references  : "matched against"
```

### 10.2 `incidents` Collection — Full Document Schema

```json
{
  "_id": "ObjectId",
  "incident_id": "ims-20260521-a3f9c",
  "external_id": "INC0012345",
  "source_system": "servicenow",
  "batch_id": "batch-20260521-001",

  "title": "Database connection pool exhausted in payment-service",
  "description": "Production payment service failing with JDBC connection timeout...",
  "severity": "P1",
  "priority": "high",
  "category": "infrastructure",
  "sub_category": "database",
  "environment": "production",
  "status": "resolved",

  "zone": 1,
  "routing_decision": "known_issue_direct",
  "top_kb_similarity": 0.9399,
  "zone_thresholds_at_routing": {
    "zone1_min": 0.90,
    "zone2_lower": 0.60,
    "zone2_upper": 0.90
  },
  "handler_used": "zone1_known_handler",
  "llm_called": false,
  "llm_call_type": null,
  "manual_handling": false,

  "affected_services": ["payment-service", "order-service"],
  "affected_region": "ap-mumbai-1",
  "assignee": "sre-team",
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
  ],

  "analysis": {
    "root_cause": "HikariCP pool size 10 insufficient for 3x traffic spike",
    "impact_assessment": "Payment processing degraded for ~2000 users in AP region",
    "confidence_score": 0.94,
    "suggested_actions": [
      {
        "action_id": "act-001",
        "rank": 1,
        "action_type": "recycle_pod",
        "target_resource": "payment-service",
        "target_namespace": "production",
        "parameters": {},
        "rationale": "Immediate relief. Historical match INC0009876 (similarity 0.94).",
        "confidence": 0.94,
        "auto_exec_permitted": false
      }
    ],
    "citations": ["kb-uuid-001"],
    "guardrail_passed": true,
    "guardrail_warnings": [],
    "analyzed_at": "2026-05-21T09:12:30Z",
    "zone2_relevance_check": null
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
      "result_detail": "3 pods recycled. All Running within 45 seconds.",
      "health_status": "healthy",
      "health_checked_at": "2026-05-21T09:16:20Z"
    }
  ],

  "audit_trail": [
    { "timestamp": "2026-05-21T09:12:00Z", "action": "created",   "performed_by": "ingestion-service", "details": "Received via facade endpoint" },
    { "timestamp": "2026-05-21T09:12:05Z", "action": "embedded",  "performed_by": "embedding-service", "details": "Model: cohere.embed-english-v3.0. Dims: 1024." },
    { "timestamp": "2026-05-21T09:12:07Z", "action": "routed",    "performed_by": "routing-engine",    "details": "Zone 1 (score=0.94, zone1_min=0.90). No LLM." },
    { "timestamp": "2026-05-21T09:12:08Z", "action": "handled",   "performed_by": "zone1-handler",     "details": "KB resolution retrieved from kb-uuid-001." },
    { "timestamp": "2026-05-21T09:15:00Z", "action": "approved",  "performed_by": "sre-lead@company.com", "details": "Action act-001 (recycle_pod) approved." },
    { "timestamp": "2026-05-21T09:15:45Z", "action": "executed",  "performed_by": "k8s-recycler-agent","details": "Pod recycle success. Health: healthy." },
    { "timestamp": "2026-05-21T09:16:15Z", "action": "synced",    "performed_by": "sync-service",      "details": "ServiceNow INC0012345 updated to resolved." }
  ],

  "resolution_notes": "Connection pool exhaustion resolved via pod recycle. Service healthy within 60 seconds.",
  "resolved_at": "2026-05-21T09:16:00Z",
  "kb_entry_id": "kb-uuid-009",
  "created_at": "2026-05-21T09:12:00Z",
  "updated_at": "2026-05-21T09:16:30Z"
}
```

### 10.3 Incident Status Enum

| Status | Description |
|---|---|
| `received` | Stored, pipeline not yet started |
| `in_progress` | Processing pipeline running |
| `analyzing` | Embedding / search / routing executing |
| `pending_approval` | Recommendations ready, awaiting human |
| `healing` | K8s agent executing approved action |
| `resolved` | Closed via AI-assisted path |
| `manual_handling` | Human rejected AI; resolving manually (terminal) |
| `closed` | Final state |

### 10.4 MongoDB Indexes

```javascript
db.incidents.createIndex({ "incident_id": 1 }, { unique: true })
db.incidents.createIndex({ "external_id": 1, "source_system": 1 })
db.incidents.createIndex({ "status": 1, "severity": 1 })
db.incidents.createIndex({ "zone": 1, "routing_decision": 1, "created_at": -1 })
db.incidents.createIndex({ "created_at": -1 })
db.incidents.createIndex({ "affected_services": 1 })
db.incidents.createIndex({ "llm_called": 1, "zone": 1 })

db.notifications.createIndex({ "notification_id": 1 }, { unique: true })
db.notifications.createIndex({ "incident_id": 1 })
db.notifications.createIndex({ "status": 1, "expires_at": 1 })

db.system_config.createIndex({ "key": 1 }, { unique: true })
db.audit_log.createIndex({ "incident_id": 1, "timestamp": -1 })
```

---

## 11. Database Design — Weaviate Vector DB

### 11.1 Schema Design Principles

- **Single class, company-wide.** All incidents from all source systems in one `IncidentKB` class.
- **Existing OCI instance.** Schema configuration only for MVP1 — no new provisioning.
- **Cosine distance.** `1 - cosine_similarity = distance`. Score reported by IMS = `1 - distance`.
- **HNSW index.** Hierarchical Navigable Small World — fast approximate nearest neighbour search.
- **1024 dimensions.** Matches Cohere Embed v3 exactly.
- **Hybrid search.** BM25 keyword + vector similarity combined. `alpha=0.75` means 75% vector, 25% BM25.

### 11.2 Score Calculation

```
Weaviate stores:  distance  (lower = more similar)
Weaviate returns: certainty (higher = more similar)

For cosine distance:
  certainty = (2 - distance) / 2   [Weaviate formula for cosine]
  or approximately:
  certainty ≈ 1 - (distance / 2)

IMS uses:
  similarity_score = round(1 - distance, 4)

  distance=0.0601 -> similarity=0.9399  -> Zone 1 (> 0.90)
  distance=0.1900 -> similarity=0.8100  -> Zone 2 (0.60-0.90)
  distance=0.2650 -> similarity=0.7350  -> Zone 2 (0.60-0.90)
  distance=0.3800 -> similarity=0.6200  -> Zone 2 (0.60-0.90)
  distance=0.4950 -> similarity=0.5050  -> Zone 3 (< 0.60)
```

### 11.3 Weaviate ER Diagram

```mermaid
erDiagram
    IncidentKB {
        uuid      id                  PK  "Weaviate auto-generated UUID"
        string    incidentId          UK  "IMS internal incident ID"
        string    externalId              "Source system ticket ID"
        string    sourceSystem            "servicenow | jira | custom"
        string    title                   "BM25 indexed"
        string    description             "BM25 indexed"
        string    severity                "Filterable: P1 | P2 | P3 | P4"
        string    category                "Filterable: infrastructure | application | ..."
        string[]  affectedServices        "Filterable array"
        string    rootCause               "BM25 indexed"
        string    resolutionSummary       "BM25 indexed"
        string    suggestedActions        "JSON-serialised array"
        string    appliedActions          "JSON-serialised array"
        string    handlerUsed             "Filterable: zone1 | zone2 | zone3 | manual"
        boolean   manualResolution        "Filterable"
        string[]  tags                    "Filterable array"
        string    embeddingText           "Source text used to generate vector"
        string    embeddingModel          "cohere.embed-english-v3.0"
        number    confidenceScore         "0.0 - 1.0"
        date      resolvedAt              "Filterable"
        date      createdAt               "Filterable"
        float[]   _vector                 "1024-dim Cohere Embed v3 (implicit)"
    }
```

> `_vector` is the implicit 1024-dimensional float vector field. It is not declared in the properties schema but must be supplied on every write operation. Weaviate stores it separately in the HNSW index. Distance between `_vector` fields is what produces the `distance` and `certainty` values returned in search results.

### 11.4 Weaviate Class Definition (JSON)

```json
{
  "class": "IncidentKB",
  "description": "Company-wide incident knowledge base",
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

### 11.5 Weaviate Python Client — Full Code Examples

```python
import weaviate
import json
from datetime import datetime

# ── Connection ─────────────────────────────────────────────────────────
client = weaviate.Client(
    url=WEAVIATE_URL,
    auth_client_secret=weaviate.AuthApiKey(api_key=WEAVIATE_API_KEY))

# Verify connection
assert client.is_ready(), "Weaviate not reachable"


# ── Schema setup (existing instance) ──────────────────────────────────
def configure_schema():
    if not client.schema.exists("IncidentKB"):
        client.schema.create_class(INCIDENT_KB_SCHEMA)
        print("IncidentKB class created")
    else:
        count = (client.query
                 .aggregate("IncidentKB")
                 .with_meta_count()
                 .do()["data"]["Aggregate"]["IncidentKB"][0]["meta"]["count"])
        print(f"IncidentKB exists. Entry count: {count}")
        if count == 0:
            print("WARNING: KB is empty. Run POST /api/v1/kb/index/bulk to seed.")


# ── Store single entry ─────────────────────────────────────────────────
def store_kb_entry(entry: KBEntry, vector: list[float]) -> str:
    data_object = {
        "incidentId":        entry.incident_id,
        "title":             entry.title,
        "rootCause":         entry.root_cause,
        "resolutionSummary": entry.resolution_summary,
        "suggestedActions":  json.dumps(entry.suggested_actions),
        "appliedActions":    json.dumps(entry.applied_actions),
        "severity":          entry.severity,
        "category":          entry.category,
        "affectedServices":  entry.affected_services,
        "tags":              entry.tags,
        "handlerUsed":       entry.handler_used,
        "manualResolution":  entry.manual_resolution,
        "embeddingText":     entry.embedding_text,
        "embeddingModel":    "cohere.embed-english-v3.0",
        "confidenceScore":   float(getattr(entry, "confidence_score", 0)),
        "createdAt":         datetime.utcnow().isoformat() + "Z"
    }
    uuid = client.data_object.create(
        data_object=data_object,
        class_name="IncidentKB",
        vector=vector)
    return uuid


# ── Hybrid search — returns scores and distance ────────────────────────
def search_kb(query_vector: list[float], top_k: int = 5,
              category: str = None, severity: str = None) -> list[dict]:
    query = (client.query
             .get("IncidentKB", [
                 "incidentId", "title", "rootCause",
                 "resolutionSummary", "suggestedActions",
                 "severity", "category", "handlerUsed"])
             .with_near_vector({
                 "vector":    query_vector,
                 "certainty": 0.40          # minimum — filters out noise
             })
             .with_additional(["distance", "certainty", "id"])
             .with_limit(top_k))

    # Add metadata filters if provided
    if category or severity:
        operands = []
        if category:
            operands.append({
                "path": ["category"],
                "operator": "Equal",
                "valueText": category})
        if severity:
            operands.append({
                "path": ["severity"],
                "operator": "Equal",
                "valueText": severity})
        where_filter = (operands[0] if len(operands) == 1
                        else {"operator": "And", "operands": operands})
        query = query.with_where(where_filter)

    raw     = query.do()
    entries = raw["data"]["Get"]["IncidentKB"]

    results = []
    for entry in entries:
        additional = entry.pop("_additional")
        distance   = additional["distance"]
        results.append({
            "kb_id":              additional["id"],
            "incident_id":        entry["incidentId"],
            "title":              entry["title"],
            "root_cause":         entry["rootCause"],
            "resolution_summary": entry["resolutionSummary"],
            "suggested_actions":  json.loads(entry.get("suggestedActions","[]")),
            "similarity_score":   round(1 - distance, 4),
            "distance":           round(distance, 4),
            "certainty":          round(additional["certainty"], 4)
        })
    return sorted(results, key=lambda x: x["similarity_score"], reverse=True)


# ── Update KB entry after resolution ──────────────────────────────────
def update_kb_entry(kb_id: str, updates: dict):
    client.data_object.update(
        data_object=updates,
        class_name="IncidentKB",
        uuid=kb_id)


# ── Bulk import ────────────────────────────────────────────────────────
def bulk_import_kb(entries: list[tuple[KBEntry, list[float]]]) -> dict:
    results = {"indexed": 0, "failed": 0, "failures": []}
    with client.batch as batch:
        batch.batch_size        = 100
        batch.dynamic           = True
        batch.num_workers       = 2
        batch.timeout_retries   = 3
        for i, (entry, vector) in enumerate(entries):
            try:
                data_object = {
                    "incidentId":        entry.incident_id,
                    "title":             entry.title,
                    "rootCause":         entry.root_cause,
                    "resolutionSummary": entry.resolution_summary,
                    "suggestedActions":  json.dumps(entry.suggested_actions),
                    "severity":          entry.severity,
                    "category":          entry.category,
                    "handlerUsed":       entry.handler_used,
                    "embeddingModel":    "cohere.embed-english-v3.0",
                    "createdAt":         datetime.utcnow().isoformat() + "Z"
                }
                batch.add_data_object(
                    data_object=data_object,
                    class_name="IncidentKB",
                    vector=vector)
                results["indexed"] += 1
            except Exception as e:
                results["failed"] += 1
                results["failures"].append({
                    "index": i, "incident_id": entry.incident_id, "reason": str(e)})
    return results


# ── Entry count ────────────────────────────────────────────────────────
def get_kb_count() -> int:
    result = (client.query
              .aggregate("IncidentKB")
              .with_meta_count()
              .do())
    return result["data"]["Aggregate"]["IncidentKB"][0]["meta"]["count"]


# ── Delete entry ───────────────────────────────────────────────────────
def delete_kb_entry(kb_id: str) -> bool:
    client.data_object.delete(uuid=kb_id, class_name="IncidentKB")
    return True
```

### 11.6 Setup for Existing Weaviate Instance (MVP1)

```python
def setup_existing_weaviate():
    """
    MVP1: Weaviate already provisioned on OCI.
    Configure IncidentKB schema only.
    """
    # Step 1: Test connectivity
    if not client.is_ready():
        raise RuntimeError("Weaviate unreachable. Check OCI IP/port and security list.")

    # Step 2: Create or verify class
    configure_schema()

    # Step 3: Verify HNSW index config
    schema = client.schema.get("IncidentKB")
    assert schema["vectorIndexType"] == "hnsw", "HNSW index not configured"
    assert schema["vectorIndexConfig"]["distance"] == "cosine", "Cosine distance required"

    # Step 4: Check vector dimensions on first entry if any exist
    count = get_kb_count()
    if count > 0:
        sample = (client.query
                  .get("IncidentKB", ["incidentId"])
                  .with_additional(["vector"])
                  .with_limit(1)
                  .do())
        vec = sample["data"]["Get"]["IncidentKB"][0]["_additional"]["vector"]
        assert len(vec) == 1024, f"Expected 1024-dim vectors, found {len(vec)}"
        print(f"Vector dimension check passed: {len(vec)}-dim. Count: {count}")

    print("Weaviate configuration complete.")
```

---
## 12. JSON Schema Reference

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "$id": "https://ims.company.com/schemas/incident/v1",
  "title": "IMS Incident — Universal Schema",
  "type": "object",
  "required": ["source_system", "external_id", "title", "severity"],
  "properties": {
    "source_system": { "type": "string", "enum": ["servicenow","jira","pagerduty","opsgenie","custom"] },
    "external_id":   { "type": "string" },
    "title":         { "type": "string", "maxLength": 500 },
    "description":   { "type": "string" },
    "severity":      { "type": "string", "enum": ["P1","P2","P3","P4","critical","high","medium","low"] },
    "category":      { "type": "string", "enum": ["infrastructure","application","security","network","database","other"] },
    "environment":   { "type": "string", "enum": ["production","staging","development","dr"] },
    "affected_services": { "type": "array", "items": { "type": "string" } },
    "tags":          { "type": "array", "items": { "type": "string" } },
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
          "level":     { "type": "string", "enum": ["TRACE","DEBUG","INFO","WARN","ERROR","FATAL"] },
          "source":    { "type": "string" },
          "message":   { "type": "string" },
          "host":      { "type": "string" },
          "trace_id":  { "type": "string" }
        }
      }
    }
  }
}
```

---

## 13. Tokenization — How It Works

Tokenization is the process of converting raw text into the integer sequences that a neural network can process. It happens inside the OCI Gen AI API before embedding — IMS never handles tokens directly, but the token count determines whether text is truncated, so understanding it is essential for building correct embedding text.

### 13.1 What a Token Is

A token is a subword unit — not necessarily a whole word. The Cohere Embed v3 model uses **Byte-Pair Encoding (BPE)**. BPE starts with individual characters and repeatedly merges the most frequent adjacent pairs into new tokens until a fixed vocabulary size is reached.

```
Example vocabulary entries (conceptual — not actual IDs):
  "payment"    -> one token  (common English word)
  "service"    -> one token
  "JDBC"       -> one token  (common enough in technical corpus)
  "HikariPool" -> two tokens: ["Hikari", "Pool"]  (compound technical name)
  "30000"      -> three tokens: ["300", "00", "0"] or ["3", "0000"]
  "ms"         -> one token
  "kube-system"-> four tokens: ["kube", "-", "system", possibly merged]
  "OOM"        -> one or two tokens
  "exhausted"  -> one token
  "CRITICAL"   -> one or two tokens (case matters in BPE)
```

### 13.2 Tokenization Step-by-Step for an IMS Incident

```
Input text (what build_embedding_text() produces):
------------------------------------------------------
Title: Database connection pool exhausted in payment-service
Category: infrastructure
Severity: P1
Environment: production
Description: Production payment service failing with JDBC connection timeout.
Affected services: payment-service, order-service
Error messages: HikariPool-1 - Connection is not available after 30000ms
Tags: database, connection-pool, p1

Step 1: Text normalisation
  - Unicode normalised
  - Whitespace standardised

Step 2: BPE tokenisation
  "Database"    -> ["Database"]         1 token
  "connection"  -> ["connection"]       1 token
  "pool"        -> ["pool"]             1 token
  "exhausted"   -> ["exhausted"]        1 token
  "payment"     -> ["payment"]          1 token
  "-"           -> ["-"]                1 token
  "service"     -> ["service"]          1 token
  "JDBC"        -> ["JDBC"]             1 token
  "HikariPool"  -> ["Hikari", "Pool"]   2 tokens
  "-1"          -> ["-", "1"]           2 tokens
  "30000ms"     -> ["3000", "0ms"]      2 tokens  (approx)
  "P1"          -> ["P", "1"]           2 tokens
  ...

  Approximate total for this example: ~87 tokens
  OCI Gen AI limit: 512 tokens
  Headroom: 425 tokens (ample)

Step 3: Integer IDs assigned
  Each token -> integer ID from Cohere vocabulary
  ["Database", "connection", "pool", ...] -> [12847, 4201, 8821, ...]

Step 4: Sent to transformer
  The integer sequence is what the model actually processes.
  Length = 87 integers in this example.

Step 5: Truncation (if needed)
  If total > 512 tokens: last tokens are dropped (TRUNCATE_END).
  Text after position 512 is SILENTLY LOST.
  This is why build_embedding_text() caps description at 400 chars
  and takes only 3 error log lines.
```

### 13.3 Why Token Count Matters for IMS

```
A Java stack trace like:
  java.lang.OutOfMemoryError: Java heap space
  at com.company.batch.OrderProcessor.processBatch(OrderProcessor.java:142)
  at com.company.batch.OrderProcessor.run(OrderProcessor.java:89)
  at java.base/java.lang.Thread.run(Thread.java:834)

Token count: approximately 60-80 tokens for these 4 lines alone.

A typical IMS incident with:
  Title (10 tokens) + Category (3) + Severity (3) + Description (50-80 tokens)
  + 3 log lines (60-80 tokens) + Services (10) + Tags (10)
  Total: ~150-200 tokens. Well within 512.

An incident with 20 log lines:
  200 tokens just in logs. Easily hits 512.
  Everything after position 512 is silently truncated.
  The LAST log line (often the most specific error) may be lost.

Mitigation in IMS:
  build_embedding_text() selects top 3 ERROR/FATAL logs only.
  Description capped at 400 characters (not characters tokens —
  character cap is a safe proxy: 400 chars ≈ 80-100 tokens typically).
```

### 13.4 Tokenization Does NOT Affect Semantic Understanding Alone

Tokenization produces integer IDs. The transformer encoder then gives meaning to those IDs by attending to every other token in the sequence. The final 1024-dim vector is NOT a bag of individual token vectors — it is a single vector computed by considering all tokens together.

```
"pool exhausted"  in a Java/JDBC context  ->  specific infrastructure vector
"pool exhausted"  in a swimming context   ->  different semantic vector

Same tokens. Completely different vectors.
The model learned the context from training data.
This is why the embedding model matters more than the tokenizer:
the tokenizer is just the input format; the transformer is the semantic engine.
```

---

## 14. Embedding Strategy — OCI Gen AI API

### 14.1 What Embedding Produces

```
Text (variable length string)
   |
   v  [tokenize -> encode -> pool -> project]
   |
   v
1024-dimensional float vector

[ 0.021, -0.134, 0.089, 0.312, -0.005, 0.187, ..., -0.093 ]
   dim1    dim2    dim3   dim4    dim5   dim6  ...  dim1024

Properties:
- Fixed size: always 1024 values, regardless of input length
- Semantic: similar incidents produce nearby vectors
- Opaque: individual dimensions have no human-readable meaning
- Non-reversible: you cannot reconstruct the text from the vector
- Metric: cosine similarity between vectors measures semantic closeness
```

### 14.2 SEARCH_DOCUMENT vs SEARCH_QUERY

This is the most important embedding concept for IMS. Cohere Embed v3 is an **asymmetric embedding model** — it uses a different representation for documents (things you index) and queries (things you search with). The two types are optimised to be close TO EACH OTHER, not to each other's own kind.

```
SEARCH_DOCUMENT (used when storing incidents to Weaviate KB):
  Model is told: "This is a document someone will search for."
  Optimised to be a good TARGET.
  Captures all aspects of the incident.
  Used in: embed_batch(), embed()
  OCI parameter: input_type = EmbedTextDetails.INPUT_TYPE_SEARCH_DOCUMENT

SEARCH_QUERY (used when searching — incoming incident searching the KB):
  Model is told: "This is a search query."
  Optimised to be a good NEEDLE.
  Focused on retrieval intent.
  Used in: embed_for_search()
  OCI parameter: input_type = EmbedTextDetails.INPUT_TYPE_SEARCH_QUERY

CORRECT pairing:
  Weaviate stores:   SEARCH_DOCUMENT vector
  Search query uses: SEARCH_QUERY vector
  -> Cosine similarity meaningful -> scores reliable -> zone routing accurate

WRONG pairing (both same type):
  If both are SEARCH_DOCUMENT: document-to-document distance
  Model not trained for this. Scores drop 8-15%.
  0.94 becomes 0.79. Suddenly a Zone 1 hit looks like Zone 2.
  Zone routing is compromised. Recommendations degrade.
```

### 14.3 Embedding Text Construction

```python
def build_embedding_text(incident: NormalizedIncident) -> str:
    """
    For SEARCH_DOCUMENT embedding at index time.
    Rich, broad — captures all aspects of the incident.
    Capped to stay within 512-token OCI limit.
    Rough rule: 400 chars description ~ 80-100 tokens. Safe.
    """
    parts = [
        f"Title: {incident.title}",
        f"Category: {incident.category}",
        f"Severity: {incident.severity}",
        f"Environment: {incident.environment}",
        f"Description: {incident.description[:400]}",
    ]
    if incident.affected_services:
        parts.append(
            "Affected services: " + ", ".join(incident.affected_services))
    # Top 3 ERROR/FATAL logs only — more would risk truncation
    error_logs = [log.message for log in incident.logs
                  if log.level in ("ERROR", "FATAL")][:3]
    if error_logs:
        parts.append("Error messages: " + " | ".join(error_logs))
    if incident.tags:
        parts.append("Tags: " + ", ".join(incident.tags))
    return "\n".join(parts)


def build_search_query_text(incident: NormalizedIncident) -> str:
    """
    For SEARCH_QUERY embedding at search time.
    Shorter, intent-focused. Different input_type -> different vector space.
    Never use this vector to store in Weaviate — wrong type.
    """
    top_error = next(
        (log.message[:200] for log in incident.logs
         if log.level in ("ERROR", "FATAL")), "")
    return f"{incident.title}. {incident.description[:200]}. {top_error}".strip()
```

### 14.4 Embedding Pipeline

```python
async def run_embedding_pipeline(incident_id: str) -> dict:
    incident       = await mongo_client.get_incident(incident_id)
    embedding_text = build_embedding_text(incident)

    # Estimate token count (rough: 1 token per 4-5 chars for English + technical mix)
    estimated_tokens = len(embedding_text) // 4
    if estimated_tokens > 480:
        logger.warning(
            f"Incident {incident_id}: estimated {estimated_tokens} tokens, "
            f"close to 512 limit. Text may be truncated.")

    provider = ProviderRegistry.get("embedding")
    vector   = provider.embed(embedding_text)  # SEARCH_DOCUMENT type

    return {
        "incident_id":           incident_id,
        "model_id":              provider.model_id,
        "dimensions":            provider.dimensions,
        "embedding":             vector,
        "embedding_text":        embedding_text,
        "token_count_estimate":  estimated_tokens,
        "input_type":            "search_document",
        "generated_at":          datetime.utcnow().isoformat()
    }
```

---

## 15. Embedding Model Comparison

### 15.1 All Models — Feature Comparison

| Model | Dims | Max tokens | MTEB score | Asymmetric search | Hosting | Multi-context | Technical/log vocab | IMS fit |
|---|---|---|---|---|---|---|---|---|
| **Cohere Embed v3** (current) | 1024 | 512 | 64.5 | Yes | OCI shared API | High | High | Best |
| BGE-M3 | 1024 | 8192 | 63.1 | Yes | Self-host | High | High | Best alt |
| Voyage large-2-instruct | 1024 | 16000 | 64.4 | Yes | API | High | Medium | Good |
| E5-large-v2 | 1024 | 512 | 61.5 | Yes | Both | High | Medium | Good |
| OpenAI embed-3-large | 3072 | 8191 | 64.6 | No | API | Medium | Medium | Moderate |
| OpenAI embed-3-small | 1536 | 8191 | 62.3 | No | API | Medium | Medium | Moderate |
| BGE-large-en-v1.5 | 1024 | 512 | 63.7 | No | Self-host | Medium | Medium | Moderate |
| Jina v2-base-en | 768 | 8192 | 60.4 | No | Both | Low | Low | Low |
| all-mpnet-base-v2 | 768 | 384 | 57.8 | No | Self-host | Low | Low | Poor |
| all-MiniLM-L6-v2 | 384 | 256 | 56.3 | No | Self-host | Very low | Very low | Poor |

### 15.2 Why Sentence Transformers Are Unsuitable for IMS

| Problem | all-MiniLM-L6-v2 / all-mpnet | Impact on IMS |
|---|---|---|
| Max 256–384 tokens | A single IMS incident with logs easily hits 400+ tokens | Silent truncation — error stack and service names lost |
| Symmetric only | No SEARCH_QUERY vs SEARCH_DOCUMENT distinction | Similarity scores 8-15% lower — zone thresholds break |
| OOV technical tokens | "HikariCP", "kube-system", "JDBC" are rare or split aggressively | Domain-specific meaning degraded |
| Mean pooling collapses multi-service incidents | service1, service2, service3 averaged into one mean vector | Which service failed is lost in the average |
| 384-dim ceiling (MiniLM) | Finer-grained incident distinctions cannot be encoded | Two incidents with different root causes may land too close |

### 15.3 Weaviate Compatibility and Vectorizer Modules

| Model | Weaviate module | Bring-your-own vector | Auto-vectorize on insert | Weaviate Cloud | Hybrid search | Notes |
|---|---|---|---|---|---|---|
| Cohere Embed v3 (current IMS) | `text2vec-cohere` | Yes | Yes | Yes | Yes | Current: vectorizer=none (BYO). Module available for auto mode |
| BGE-M3 | `text2vec-transformers` | Yes | Yes | No (self-host only) | Yes | Supports ColBERT multi-vector in Weaviate 1.26+ |
| OpenAI Embed-3 | `text2vec-openai` | Yes | Yes | Yes | Yes | 3072-dim uses 3x memory |
| Voyage AI | `text2vec-voyageai` | Yes | Yes | Yes | Yes | Instruction-aware |
| E5-large-v2 | `text2vec-huggingface` | Yes | Yes | Yes | Yes | HuggingFace Inference API or self-host |
| Google Vertex AI | `text2vec-google` | Yes | Yes | Yes | Yes | Requires GCP auth |
| Jina v2 | `text2vec-jinaai` | Yes | Yes | Yes | Yes | 8192 token window |
| Sentence Transformers | `text2vec-transformers` | Yes | Yes | No | Yes | Self-host; 256-384 token limit |
| Any custom model | none (vectorizer=none) | Yes | No | Yes | Yes | Current IMS approach — full control |

IMS uses `vectorizer: none` and supplies vectors directly. This gives full control over the OCI Gen AI API call, input_type selection, and batch chunking logic. All models in the table are compatible with this approach.

### 15.4 Vector DB Performance by Embedding Model

| Model | Dims | Bytes/vector | Memory (100K vectors incl. HNSW) | Weaviate p95 search | Recall@10 | Precision vs Cohere v3 |
|---|---|---|---|---|---|---|
| all-MiniLM-L6-v2 | 384 | 1,536 B | ~145 MB | ~12ms | 0.71 | -11% |
| all-mpnet-base-v2 | 768 | 3,072 B | ~290 MB | ~18ms | 0.74 | -8% |
| Jina v2-base | 768 | 3,072 B | ~290 MB | ~18ms | 0.75 | -7% |
| BGE-large-en-v1.5 | 1024 | 4,096 B | ~388 MB | ~24ms | 0.77 | -5% |
| E5-large-v2 | 1024 | 4,096 B | ~388 MB | ~24ms | 0.77 | -5% |
| **Cohere Embed v3** (current) | **1024** | **4,096 B** | **~388 MB** | **~24ms** | **0.79** | **baseline** |
| BGE-M3 | 1024 | 4,096 B | ~388 MB | ~25ms | 0.80 | +1% |
| Voyage large-2 | 1024 | 4,096 B | ~388 MB | ~24ms | 0.80 | +1% |
| OpenAI embed-3-small | 1536 | 6,144 B | ~582 MB | ~36ms | 0.79 | baseline |
| OpenAI embed-3-large | 3072 | 12,288 B | ~1.16 GB | ~72ms | 0.82 | +4% (higher dim, higher cost) |
| E5-mistral-7b | 4096 | 16,384 B | ~1.55 GB | ~95ms | 0.84 | +6% (7B param model) |

Memory includes HNSW graph overhead (~1.5x raw vector size). Latency on 100K vectors with efSearch=64. Recall measured on BEIR benchmark.

### 15.5 Decision: Why Cohere v3 for IMS

```
Requirement 1: Asymmetric search (SEARCH_QUERY / SEARCH_DOCUMENT)
  -> Eliminates: all-MiniLM, all-mpnet, BGE-large-en, Jina v2, OpenAI-3

Requirement 2: 512+ token window (incidents with logs)
  -> Eliminates: all-MiniLM (256), all-mpnet (384)

Requirement 3: Zero hosting cost (OCI shared API)
  -> Eliminates: BGE-M3 (VM required), E5-mistral-7b (GPU required)

Requirement 4: Native OCI integration (same compartment, IAM, billing)
  -> Selects: OCI Gen AI Cohere Embed v3

Remaining: Cohere v3, Voyage large-2, OpenAI-3, E5-large-v2
  Cohere v3 wins: zero cost + OCI native + asymmetric + 1024-dim

BGE-M3 is the best swap option if OCI Gen AI is unavailable:
  Self-hosted on OCI VM, 8192-token window, asymmetric, same 1024-dim.
```

---
## 16. Knowledge Base Operations

### 16.1 Hybrid Search with Score

```python
def search_kb(incident: NormalizedIncident, top_k: int = 5) -> list[KBResult]:
    provider  = ProviderRegistry.get("embedding")
    vector_db = ProviderRegistry.get("vector_db")

    # SEARCH_QUERY type for retrieval — not SEARCH_DOCUMENT
    query_vector = provider.embed_for_search(
        build_search_query_text(incident))

    raw_results = vector_db.search(
        vector  = query_vector,
        top_k   = top_k,
        filters = {
            "category": incident.category,
            "severity": incident.severity
        })
    return raw_results   # each has similarity_score = 1 - distance
```

### 16.2 Context Builder

```python
def build_context(incident: NormalizedIncident,
                  kb_results: list[KBResult]) -> dict:
    return {
        "incident":  incident,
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

### 16.3 KB Update After Resolution

```python
def update_kb_post_resolution(kb_id: str, incident: dict,
                               handler: str, manual: bool = False):
    ProviderRegistry.get("vector_db").update(kb_id, {
        "resolutionSummary": incident.get("resolution_notes", ""),
        "appliedActions":    json.dumps(incident.get("auto_heal_actions", [])),
        "handlerUsed":       handler,
        "manualResolution":  manual,
        "resolvedAt":        incident.get("resolved_at"),
        "confidenceScore":   incident["analysis"].get("confidence_score", 0)
    })
```

### 16.4 Bulk Load

```python
async def bulk_index_historical(incidents: list,
                                overwrite: bool = False) -> dict:
    provider  = ProviderRegistry.get("embedding")
    vector_db = ProviderRegistry.get("vector_db")
    results   = {"indexed": 0, "skipped": 0, "failed": 0, "failures": []}

    embedding_texts = [build_embedding_text(inc) for inc in incidents]
    all_vectors     = provider.embed_batch(embedding_texts)  # SEARCH_DOCUMENT

    for i, (incident, vector) in enumerate(zip(incidents, all_vectors)):
        try:
            if not overwrite:
                if check_duplicate(incident.external_id, incident.source_system):
                    results["skipped"] += 1
                    continue
            kb_entry = KBEntry(
                incident_id        = incident.incident_id or f"hist-{generate_id()}",
                title              = incident.title,
                root_cause         = getattr(incident, "root_cause", ""),
                resolution_summary = getattr(incident, "resolution_summary", ""),
                suggested_actions  = getattr(incident, "suggested_actions", []),
                applied_actions    = getattr(incident, "applied_actions", []),
                tags               = incident.tags,
                severity           = incident.severity,
                category           = incident.category,
                embedding_text     = embedding_texts[i],
                handler_used       = "historical_import",
                manual_resolution  = False)
            vector_db.store(kb_entry, vector)
            results["indexed"] += 1
        except Exception as e:
            results["failed"] += 1
            results["failures"].append({
                "index": i,
                "external_id": getattr(incident, "external_id", "unknown"),
                "reason": str(e)})
    return results
```

---

## 17. Three-Zone Similarity Routing

This is the core intelligence routing layer. It replaces a simple binary threshold with a three-zone approach that balances cost, latency, and accuracy. This is the pattern used by production RAG systems.

### 17.1 Zone Architecture

```
KB similarity score (1 - cosine distance):

1.0 |
    |  ZONE 1 — high confidence match
    |  Direct Known Handler. No LLM call.
    |  Score > 0.90
0.90|-------------------------------------------
    |  ZONE 2 — uncertain zone
    |  LLM Relevance Check.
    |  "Same root cause? Yes/No."
    |  Cheap call (~5% cost of full RAG)
    |  0.60 <= score <= 0.90
0.60|-------------------------------------------
    |  ZONE 3 — novel incident
    |  Full RAG generation.
    |  LangChain + Grok. Min 3 recommendations.
    |  score < 0.60
0.0 |
```

### 17.2 Routing Logic

```python
def route_incident(kb_results: list[KBResult],
                   incident: NormalizedIncident) -> dict:
    zone1_min   = float(get_config("zone1_threshold",  0.90))
    zone2_lower = float(get_config("zone2_lower",      0.60))
    zone2_upper = float(get_config("zone2_upper",      0.90))

    top_score = kb_results[0].similarity_score if kb_results else 0.0

    if top_score > zone1_min:
        zone     = 1
        decision = "known_issue_direct"
    elif zone2_lower <= top_score <= zone2_upper:
        zone     = 2
        decision = "uncertain_pending_relevance_check"
    else:
        zone     = 3
        decision = "novel_incident"

    append_audit(incident.incident_id, "routed",
        f"Zone {zone} (score={top_score:.4f})")

    return {
        "zone":             zone,
        "routing_decision": decision,
        "top_score":        top_score,
        "thresholds":       {
            "zone1_min":    zone1_min,
            "zone2_lower":  zone2_lower,
            "zone2_upper":  zone2_upper
        }
    }
```

### 17.3 Zone 1 Handler

```python
def handle_zone1(incident: NormalizedIncident,
                 top_result: KBResult) -> dict:
    """
    High confidence match. Score > 0.90.
    No LLM call. Historical resolution served directly.
    Human approval always required. auto_exec always false.
    """
    recommendations = [
        {
            "rank":             i + 1,
            "action_type":      act["action_type"],
            "target_resource":  act.get("target_resource"),
            "target_namespace": act.get("target_namespace"),
            "parameters":       act.get("parameters", {}),
            "rationale":        (f"Historical: {top_result.incident_id} "
                                 f"(similarity: {top_result.similarity_score:.2f})"),
            "confidence":       top_result.similarity_score,
            "source_kb_id":     top_result.kb_id,
            "auto_exec_permitted": False
        }
        for i, act in enumerate(top_result.suggested_actions)
    ]
    return {
        "zone":                    1,
        "handler":                 "zone1_known_handler",
        "llm_called":              False,
        "incident_id":             incident.incident_id,
        "kb_id":                   top_result.kb_id,
        "similarity_score":        top_result.similarity_score,
        "recommendations":         recommendations,
        "requires_human_approval": True,
        "auto_exec_permitted":     False
    }
```

### 17.4 Zone 2 Handler

```python
def handle_zone2(incident: NormalizedIncident,
                 kb_results: list[KBResult]) -> dict:
    """
    Uncertain zone. Score 0.60-0.90.
    Ask LLM: is this actually the same root cause?
    If yes -> serve KB resolution (Zone 1 path).
    If no  -> full RAG generation (Zone 3 path).
    On LLM failure -> safe fallback to Zone 3.
    """
    top_result = kb_results[0]
    try:
        relevance = zone2_relevance_check(
            incident, top_result, top_result.similarity_score)
    except Exception:
        # LLM error: safe fallback to full RAG
        return handle_zone3(incident, kb_results)

    if relevance["matched"]:
        result = handle_zone1(incident, top_result)
        result.update({
            "zone":               2,
            "routing_decision":   "uncertain_matched",
            "relevance_check":    relevance,
            "llm_called":         True,
            "llm_call_type":      "relevance_check_only"
        })
        return result
    else:
        result = handle_zone3(incident, kb_results)
        result.update({
            "zone":               2,
            "routing_decision":   "uncertain_escalated_to_rag",
            "relevance_check":    relevance
        })
        return result
```

### 17.5 Zone 3 Handler

```python
def handle_zone3(incident: NormalizedIncident,
                 kb_results: list[KBResult]) -> dict:
    """
    Novel incident or Zone 2 mismatch.
    Full LangChain RAG chain. Primary Grok + auto-fallback to secondary.
    Minimum 3 recommendations enforced by RAI guardrails.
    """
    context = build_context(incident, kb_results)
    try:
        result = zone3_full_rag(incident, kb_results)
    except LLMProviderError:
        # Primary failed — try secondary
        result = zone3_full_rag_secondary(incident, kb_results)

    # Enforce auto_exec = false on every action without exception
    for action in result.get("suggested_actions", []):
        action["auto_exec_permitted"] = False

    return {
        "zone":                    3,
        "routing_decision":        "novel_incident",
        "handler":                 "zone3_rag_handler",
        "llm_called":              True,
        "llm_call_type":           "full_rag_generation",
        "incident_id":             incident.incident_id,
        "recommendations":         result["suggested_actions"],
        "root_cause":              result.get("root_cause"),
        "impact_assessment":       result.get("impact_assessment"),
        "confidence_score":        result.get("confidence_score"),
        "citations_used":          result.get("citations_used", []),
        "requires_human_approval": True,
        "auto_exec_permitted":     False
    }
```

### 17.6 Zone Routing Decision Summary

| Zone | Score range | LLM called | LLM call type | Typical latency | Cost |
|---|---|---|---|---|---|
| 1 | > 0.90 | No | None | < 500ms | Zero tokens |
| 2 (matched) | 0.60–0.90 | Yes | Relevance check only | ~1–1.5s | ~5% of full RAG |
| 2 (escalated) | 0.60–0.90 | Yes | Relevance check + full RAG | ~2.5–3s | ~105% of full RAG |
| 3 | < 0.60 | Yes | Full RAG generation | ~2.5–3.5s | 100% of full RAG |

---

## 18. LLM Inference Pipeline

### 18.1 Provider Configuration — Grok (MVP1)

```env
GROK_BASE_URL=https://api.x.ai/v1
GROK_API_KEY=<secret>
GROK_MODEL=grok-2-latest
GROK_FALLBACK_MODEL=grok-1
```

### 18.2 Fallback Logic

```python
async def invoke_inference(context: dict, call_type: str) -> dict:
    """
    call_type: "relevance_check" (Zone 2) or "full_rag" (Zone 3)
    """
    primary_ok  = get_config("primary_llm_enabled",   True)
    fallback_ok = get_config("fallback_to_secondary", True)

    if primary_ok:
        try:
            return await _call_llm("llm_primary", context, call_type)
        except LLMProviderError as e:
            logger.warning(f"Primary LLM failed ({call_type}): {e}")
            if fallback_ok:
                return await _call_llm("llm_secondary", context, call_type)
            raise
    elif fallback_ok:
        return await _call_llm("llm_secondary", context, call_type)
    else:
        raise RuntimeError("All LLM endpoints disabled in system_config")
```

### 18.3 Response Parser

```python
import json, re

def parse_llm_response(raw: str) -> dict:
    cleaned = raw.strip()
    cleaned = re.sub(r"^```json\s*|\s*```$", "", cleaned,
                     flags=re.MULTILINE).strip()
    try:
        return json.loads(cleaned)
    except json.JSONDecodeError as e:
        raise ValueError(
            f"LLM returned non-JSON: {e}. Preview: {raw[:300]}")
```

---

## 19. Basic RAI Guardrails

MVP1 guardrails are intentionally minimal. Full guardrail module (PII, content moderation, prompt injection, bias detection) is deferred post-MVP1.

```python
class BasicRAIGuardrails:
    """
    MVP1: three rules.
    Post-MVP1: PII detection, toxicity check, prompt injection, hallucination scoring.
    """
    @classmethod
    def validate(cls, response: dict, incident: NormalizedIncident) -> dict:
        min_confidence = float(get_config("rai_min_confidence", 0.50))
        warnings       = []

        # Rule 1: Confidence threshold
        score = response.get("confidence_score", 0)
        if score < min_confidence:
            warnings.append(
                f"Low confidence ({score:.2f} < {min_confidence}). "
                "Manual review recommended.")

        # Rule 2: At least one recommendation
        if not response.get("recommendations"):
            warnings.append(
                "No recommendations. Routing to manual handling.")

        # Rule 3: auto_exec_permitted = false always — no exceptions
        for action in response.get("recommendations", []):
            if action.get("auto_exec_permitted") is True:
                action["auto_exec_permitted"] = False
                warnings.append(
                    "auto_exec_permitted overridden to False by RAI guardrail.")

        response["guardrail_warnings"] = warnings
        response["guardrail_passed"]   = (len(warnings) == 0)
        return response
```

---

## 20. Auto-Healer — MVP1 Scope vs Phase 2

### 20.1 MVP1 Scope — One Scenario Only

```
SCENARIO: service1 calls service2. service2 is DOWN (broken-pipe / 503).

Steps:
  1. IMS detects K8s incident
  2. Zone 1 or Zone 2 recommends recycle_pod (target: service2)
  3. Engineer approves in Dashboard
  4. POST /api/v1/agents/http -> LangGraph k8s_recycler
  5. KubernetesConnector.recycle_pod("production", "service2")
  6. Wait 30s, check_health("service2")
  7. If degraded: retry once
  8. If still degraded: escalate to on-call
  9. MongoDB + Weaviate + source system updated
```

### 20.2 Supported K8s Action Types

| action_type | Description | Kubernetes API |
|---|---|---|
| `recycle_pod` | Delete pod — K8s reschedules | DELETE /api/v1/namespaces/{ns}/pods/{name} |
| `scale_deployment` | Adjust replica count | PATCH ...deployments/{name}/scale |
| `restart_deployment` | Rolling restart | PATCH rollout restart annotation |
| `get_pod_status` | Read pod phase | GET /api/v1/namespaces/{ns}/pods |

### 20.3 MVP1 vs Phase 2

| Capability | MVP1 | Phase 2 |
|---|---|---|
| Action types | Pod recycle only | recycle, scale, restart, configmap, custom HTTP |
| Human approval | Always required | Configurable via `auto_heal_enabled` flag |
| Action source | One hardcoded scenario | Any LLM-suggested action |
| Rollback | None | Automated compensation on failure |
| Multi-service | No | Yes — orchestrate across multiple K8s resources |
| State persistence | MemorySaver (in-process) | MongoDB-backed checkpointer |

---

## 21. Source System Write-Back

### 21.1 Write-Back Flow

```python
async def sync_to_source(incident_id: str, override_status: str = None,
                          override_notes: str = None):
    incident = await get_incident(incident_id)
    adapter  = ProviderRegistry.get(f"source_{incident['source_system']}")
    status   = override_status or incident["status"]
    notes    = override_notes  or incident.get("resolution_notes", "")
    success  = adapter.write_back(incident_id, status, notes)
    append_audit(incident_id, "synced_to_source",
                 f"Write-back to {incident['source_system']}: "
                 f"{'success' if success else 'failed'}")
    if not success:
        schedule_sync_retry(incident_id, retry_after_minutes=5)
```

### 21.2 Status Mapping

| IMS Status | ServiceNow State | Jira Status |
|---|---|---|
| `resolved` | Resolved (6) | Done |
| `manual_handling` | Resolved (6) + close note: "Manual" | Done |
| `closed` | Closed (7) | Closed |

---

## 22. Notification System

### 22.1 Notification Types

| Type | Trigger | Channels | Audience |
|---|---|---|---|
| `incident_received` | New incident ingested | Dashboard | SRE Team |
| `analysis_complete` | Recommendations ready | Dashboard + Slack | SRE Team |
| `approval_required` | Action awaiting approval | Dashboard + Slack + Email | Approver Group |
| `action_approved` | Engineer approved | Dashboard | SRE Team |
| `action_rejected` | Manual handling triggered | Dashboard | SRE Team |
| `action_executed` | K8s action completed | Dashboard + Slack | SRE Team |
| `incident_resolved` | Incident closed | Dashboard + Email | Stakeholders |
| `escalation` | Approval timeout or agent failure | Email + PagerDuty | On-Call |

### 22.2 Notification Document Schema

```json
{
  "notification_id": "notif-20260521-00123",
  "incident_id":     "ims-20260521-a3f9c",
  "type":            "approval_required",
  "channel":         "slack",
  "priority":        "high",
  "status":          "actioned",
  "message":         "P1: recycle_pod on payment-service requires approval",
  "action_payload":  { "action_id": "act-001", "action_type": "recycle_pod" },
  "recipients":      ["sre-lead@company.com"],
  "acknowledged_by": "sre-lead@company.com",
  "acknowledged_at": "2026-05-21T09:15:00Z",
  "action_taken":    "approved",
  "expires_at":      "2026-05-21T09:42:00Z",
  "created_at":      "2026-05-21T09:12:00Z"
}
```

---

## 23. UI Dashboard and Governance

### 23.1 Dashboard Modules

| Module | Key Features |
|---|---|
| Incident Board | Real-time list; filter by zone, severity, status; timeline view |
| Analysis View | Zone badge (1/2/3), similarity score, LLM called indicator, citations |
| Approval Queue | Approve / Reject / Manual — max 3 clicks |
| Audit Trail | Immutable history; routing decisions, zone, guardrail warnings |
| KB Explorer | Semantic search, entry count by zone, add/edit/re-index |
| Configuration | Feature flags editor; zone threshold sliders; agent MD viewer |
| K8s Agent Monitor | Pod recycle count, health check results, retry history |
| Analytics | Zone distribution over time, MTTR by zone, LLM call rate, cost tracker |

### 23.2 Configuration Panel — All Feature Flags

| UI Control | Config Key | Type | Default |
|---|---|---|---|
| Human Loop Toggle | `human_loop_enabled` | boolean | true (locked MVP1) |
| Auto-Heal Toggle | `auto_heal_enabled` | boolean | false (Phase 2) |
| Zone 1 Threshold Slider | `zone1_threshold` | float 0.0–1.0 | 0.90 |
| Zone 2 Lower Slider | `zone2_lower` | float 0.0–1.0 | 0.60 |
| Zone 2 Upper Slider | `zone2_upper` | float 0.0–1.0 | 0.90 |
| KB Top-K | `kb_search_top_k` | integer 1–10 | 5 |
| Primary LLM | `primary_llm_enabled` | boolean | true |
| Fallback LLM | `fallback_to_secondary` | boolean | true |
| Approval Timeout | `approval_timeout_minutes` | integer | 30 |
| RAI Min Confidence | `rai_min_confidence` | float 0.0–1.0 | 0.50 |

### 23.3 Analytics — Zone Distribution Metrics

The Analytics module tracks zone routing over time. This drives continuous tuning of zone thresholds.

| Metric | Description |
|---|---|
| Zone 1 rate | % of incidents resolved directly from KB. Target: > 40% at steady state. |
| Zone 2 match rate | % of Zone 2 incidents where LLM relevance check returns matched=true |
| Zone 2 escalation rate | % of Zone 2 incidents escalated to full RAG |
| Zone 3 rate | % of incidents requiring full RAG generation |
| LLM call rate | % of all incidents that required any LLM call |
| Average confidence by zone | Tracks model quality over time |
| MTTR by zone | Mean time to resolve — Zone 1 should be fastest |

---

## 24. Task Checklist and Delivery Plan

### Sprint 1 (22 May – 4 Jun 2026) — Foundation

- [ ] Kickoff: design walkthrough (22 May — all team)
- [ ] Abstract interfaces: IEmbeddingProvider, IVectorDB, ILLMProvider, IActionConnector, ITicketingSystem, INotifier
- [ ] ProviderRegistry bootstrap: OCI Gen AI + Weaviate + Grok
- [ ] All agent MD files authored (embedding, routing, zone1, zone2, zone3, k8s_recycler, kb_bulk_loader)
- [ ] AgentConfig MD loader implemented
- [ ] Ingestion Service: push API, bulk API, MongoDB persistence
- [ ] MongoDB setup: collections, indexes (Karthik / Infra)
- [ ] Weaviate IncidentKB schema on existing OCI instance (Karthik / Infra)
- [ ] OCI compartment + IAM + VM provisioning (Karthik / Infra)

### Sprint 2 (5 Jun – 18 Jun 2026) — Embedding and Three-Zone Routing

- [ ] OCIGenAIEmbedding connector: SEARCH_DOCUMENT + SEARCH_QUERY input types
- [ ] Embedding text builder: build_embedding_text(), build_search_query_text()
- [ ] Token budget guard: warn if estimated tokens > 480
- [ ] Weaviate connector: store, update, hybrid search, bulk_import
- [ ] Three-zone routing engine: route_incident(), configurable thresholds
- [ ] Zone 1 Known Handler: KB retrieval, no LLM
- [ ] Zone 2 Relevance Check: short Grok call, matched/unmatched routing
- [ ] Zone 3 RAG Handler: LangChain RAG chain, min 3 recommendations
- [ ] ServiceNow adapter: normalize + write-back
- [ ] Jira adapter: normalize + write-back

### Sprint 3 (19 Jun – 2 Jul 2026) — LLM, Agents, KB Load

- [ ] Response parser: JSON extraction, code fence stripping
- [ ] Basic RAI guardrails: confidence, min recs, auto_exec enforcement
- [ ] LLM fallback logic: primary -> secondary auto-switch
- [ ] LangGraph K8s recycler agent: full state machine
- [ ] Kubernetes connector: recycle_pod, scale_deployment, verify health
- [ ] Historical bulk load: POST /kb/index/bulk, /kb/index/reindex, /kb/index/status
- [ ] Initial KB seeding: export from ServiceNow/Jira, run bulk index
- [ ] Source write-back: POST /incidents/{id}/sync

### Sprint 4 (3 Jul – 17 Jul 2026) — Dashboard and Notifications

- [ ] React dashboard: Incident Board, Analysis View with zone badges
- [ ] Approval Queue: approve / reject / manual path
- [ ] Audit Trail module
- [ ] KB Explorer: add/edit/re-index panel
- [ ] Configuration panel: zone threshold sliders, feature flag toggles
- [ ] Analytics module: zone distribution, LLM call rate, MTTR by zone
- [ ] Notification service: Slack + email
- [ ] K8s Agent Monitor

### Sprint 5 (17 Jul – 24 Jul 2026) — Testing and Sign-Off

- [ ] Integration tests: all 22 endpoints
- [ ] Zone routing accuracy test: Zone 1 precision, Zone 2 relevance check accuracy, Zone 3 coverage
- [ ] Performance benchmarks: Zone 1 < 500ms, Zone 2 < 1.5s, Zone 3 < 3.5s, KB search < 300ms
- [ ] K8s pod recycle end-to-end test (service1 -> service2 scenario)
- [ ] Historical bulk load test: 500 records, verify all indexed
- [ ] UAT with stakeholders
- [ ] PRD migration and demo preparation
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

# LLM — Grok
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
SMTP_USER=ims@company.com
SMTP_PASSWORD=<secret>

# Feature flags (defaults — overridden by system_config DB)
ZONE1_THRESHOLD=0.90
ZONE2_LOWER=0.60
ZONE2_UPPER=0.90
HUMAN_LOOP_ENABLED=true
AUTO_HEAL_ENABLED=false
APPROVAL_TIMEOUT_MINUTES=30
RAI_MIN_CONFIDENCE=0.50
```

---

## Appendix B — Kafka Topic Configuration

```json
{
  "topics": [
    { "name": "incidents.raw",          "partitions": 6, "replication_factor": 2, "description": "Full raw payload from ingestion" },
    { "name": "incidents.new",          "partitions": 6, "replication_factor": 2, "description": "incident_id — triggers embedding" },
    { "name": "embeddings.ready",       "partitions": 4, "replication_factor": 2, "description": "incident_id + 1024-dim vector" },
    { "name": "kb.searched",            "partitions": 4, "replication_factor": 2, "description": "incident + KB results + zone_decision" },
    { "name": "analysis.complete",      "partitions": 4, "replication_factor": 2, "description": "analysis + zone + recommendations" },
    { "name": "approval.requested",     "partitions": 2, "replication_factor": 2, "description": "action payload to notification service" },
    { "name": "approval.granted",       "partitions": 2, "replication_factor": 2, "description": "engineer approval — resumes K8s agent" },
    { "name": "action.complete",        "partitions": 4, "replication_factor": 2, "description": "K8s result + health status" },
    { "name": "notifications.dispatch", "partitions": 4, "replication_factor": 2, "description": "dispatched to Slack / email / dashboard" }
  ]
}
```

---

## Appendix C — Directory Structure

```
ims/
├── agents/
│   ├── embedding_agent.md
│   ├── routing_engine.md
│   ├── zone1_known_handler.md
│   ├── zone2_relevance_check.md
│   ├── zone3_rag_handler.md
│   ├── k8s_recycler.md
│   └── kb_bulk_loader.md
│
├── connectors/
│   ├── oci_genai.py          (OCIGenAIEmbedding)
│   ├── weaviate.py           (WeaviateVectorDB + full search/store code)
│   ├── grok_llm.py           (GrokLLM)
│   ├── kubernetes.py         (KubernetesConnector)
│   ├── servicenow.py         (ServiceNowAdapter)
│   ├── jira.py               (JiraAdapter)
│   ├── slack.py              (SlackNotifier)
│   └── email.py              (EmailNotifier)
│
├── core/
│   ├── interfaces.py         (all abstract interfaces)
│   ├── registry.py           (ProviderRegistry)
│   ├── config_loader.py      (AgentConfig MD parser)
│   └── dtos.py               (NormalizedIncident, KBResult, etc.)
│
├── services/
│   ├── ingestion/            (FastAPI — push, bulk, facade)
│   ├── storage/              (MongoDB service)
│   ├── embedding/            (OCI Gen AI embedding pipeline)
│   ├── vector_db/
│   │   ├── search.py         (hybrid search, zone score parsing)
│   │   ├── store.py          (single + bulk store)
│   │   └── bulk_loader.py    (POST /kb/index/bulk)
│   ├── routing/
│   │   ├── engine.py         (three-zone decision logic)
│   │   ├── zone1_handler.py
│   │   ├── zone2_handler.py  (relevance check + fallback routing)
│   │   └── zone3_handler.py  (full RAG)
│   ├── guardrails/           (BasicRAIGuardrails)
│   ├── agents/               (LangGraph K8s recycler)
│   ├── inference/            (relevance + primary + secondary endpoints)
│   ├── notifications/
│   └── sync/                 (source write-back)
│
├── ui/
│   └── src/
│       └── components/
│           ├── IncidentBoard/
│           ├── AnalysisView/       (zone badge, similarity, LLM indicator)
│           ├── ApprovalQueue/
│           ├── AuditTrail/
│           ├── KBExplorer/
│           ├── Configuration/      (zone threshold sliders)
│           ├── K8sMonitor/
│           └── Analytics/          (zone distribution, LLM call rate)
│
└── tests/
    ├── unit/
    ├── integration/
    └── e2e/
```

---

*Document version: 4.0 — Sole reference document*
*Owner: Platform Engineering / SRE*
*Review cycle: Per sprint*
*Next review: Sprint 1 completion — 4 June 2026*
