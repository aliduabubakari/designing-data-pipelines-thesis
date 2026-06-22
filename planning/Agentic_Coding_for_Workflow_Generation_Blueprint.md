# Agentic Coding for Workflow Generation — Chapter Blueprint

> **Plan for a new companion chapter (Companion Chapter D)**  
> Abubakar Alidu · June 2026

---

## 1. Positioning Decision

### Where this fits in the thesis

This chapter is proposed as **Companion Chapter D**, joining the existing companion-chapter family:

| Label | Title | Status |
|-------|-------|--------|
| ChX A | Failure Analysis and Bounded Repair | Drafted (`ChX_failure_Analysis/`) |
| ChX B | Model Sufficiency for Direct Workflow Generation | Drafted (`ChX_Model_Sufficiency...tex`) |
| ChX C | Semantic Enrichment Pipelines as a Structured Workflow Class | Drafted (`ChX_Semantic_Enrichment...tex`) |
| **ChX D** | **Agentic Coding for Workflow Generation** | **This plan** |

### Why a companion chapter (not a core chapter)

The core thesis spine (Chapters 1–12) argues a single proposition:

> Reliable LLM-assisted pipeline generation is a design-time lifecycle problem: informal intent → validated intermediate representations → target-aware executable artifacts → bounded repair.

The core chapters treat coding agents as *infrastructure* — the thing that runs the prompts and emits the code. They do not examine coding agents as *objects of study* themselves. This companion chapter fills that gap by examining:

1. **How coding agents work** — design patterns, architecture, capability models
2. **What existing coding agents offer** for workflow code generation — strengths and weaknesses
3. **How OPOS-decomposed skills** (PipeSpec, OrchSpec, pipeline-codegen) integrate with coding agents to create a complete workflow-generation toolchain

### Relationship to existing chapters

| Existing chapter | How the companion chapter relates |
|-----------------|-----------------------------------|
| Ch03 (Methodology) | The companion chapter operationalizes the "Methodological Role of Agentic and Tool-Augmented Assistance" (§3.15) into a concrete survey of coding-agent architectures |
| Ch04 (Toolbox) | The companion chapter shows how PipeSpec, OPOS, and pipeline-codegen become *skills* consumable by general-purpose coding agents, extending the toolbox's reach |
| Ch06 (LLM Methodology) | The companion chapter provides the architectural survey that Ch06's §6.13 ("Tool Use, Modular Prompting, and Agentic Assistance") references in summary form |
| Ch10 (Agentic Workflow Gen) | The companion chapter complements Ch10 by examining the *agent infrastructure*, not the generation outcome — Ch10 asks "does OPOS help?" while ChXD asks "which coding agents can use OPOS effectively?" |
| Ch11 (Failure & Repair) | The companion chapter discusses how coding-agent architectures handle repair loops, authority boundaries, and escalation |

---

## 2. Chapter Argument (Core Claim)

The chapter's central claim:

> **General-purpose coding agents can be adapted for reliable workflow code generation when (a) workflow-domain knowledge is packaged as agent-consumable skills (SKILL.md), (b) those skills enforce the thesis lifecycle (PipeSpec → OrchSpec → target code → validation), and (c) the agent's architecture respects authority boundaries between LLM-proposed content and deterministic validation gates.**

This claim mirrors the main thesis argument but shifts focus from "what the lifecycle does" to "what coding-agent infrastructure enables."

---

## 3. Proposed Chapter Structure (13 sections)

### §1 — Purpose and Positioning

- Why a chapter about coding agents belongs in a thesis about pipeline generation
- Relationship to the companion-chapter family
- What this chapter does and does not claim
- Reader's guide: the chapter can be read as a standalone survey or as a companion to Ch06 and Ch10

### §2 — What is Agentic Coding?

- Definition: coding agents as systems where LLMs use tools, maintain context, and iteratively produce software artifacts
- Distinction from: simple code completion (Copilot), single-turn code generation, traditional code generators
- Key architectural components:
  - LLM core (provider, model, thinking level)
  - Tool system (read, write, edit, bash, custom tools)
  - Context management (system prompt, project files, session history, compaction)
  - Control loop (prompt → tool calls → results → prompt → ...)
  - Permission/authority model (sandbox, trust, approval gates)
- The agentic coding spectrum: from thin wrappers to full multi-agent architectures

### §3 — Design Patterns and Architecture for Agentic Coding Agents

A systematic taxonomy of architectural patterns observed across the current coding-agent landscape:

#### 3.1 The Single-Agent Loop
- One LLM, tool set, and control loop
- Examples: early Codex CLI, minimal pi configurations, basic OpenCode setups
- Strengths: simplicity, predictability, easy debugging
- Weaknesses for workflow generation: single model must handle both domain understanding AND target-specific code idioms; no separation of concerns

#### 3.2 The Skill-Augmented Agent
- Single agent + domain-specific SKILL.md files loaded into context
- Skills act as structured prompts that constrain and guide the agent
- Examples: pi with skills, Claude Code with CLAUDE.md instructions
- Relevance to workflow generation: PipeSpec/OrchSpec/codegen SKILL.md files are instances of this pattern
- Key design decision: when does a skill *advise* vs *constrain* vs *enforce*?

#### 3.3 The Multi-Agent / Sub-Agent Architecture
- Orchestrator agent delegates to specialized sub-agents
- Sub-agents may share or have independent tool sets, context windows, and model selections
- Examples: pi-subagents (tintinweb), rpiv-mono (juicesharp), Claude Code sub-agents
- Relevance: an orchestrator agent could delegate PipeSpec extraction to one sub-agent, OrchSpec normalization to another deterministic tool, and target-code rendering to a third
- Patterns: hierarchical, peer-to-peer, blackboard, sequential pipeline

#### 3.4 The Extension-Based Architecture
- Agent core + plugin/extension system for custom tools, commands, UI
- Extensions can register: tools, commands, keybindings, event handlers, UI components
- Examples: pi extensions (e.g., @barlevalon/skills), Claude Code MCP servers, OpenCode plugins
- Relevance: validation tools (orcheval), KB services, and target renderers become extension-registered tools

#### 3.5 The Deterministic-LLM Hybrid
- Core graph/structural decisions are deterministic; LLM fills in task bodies, documentation, edge cases
- Matches the OPOS philosophy: graph wiring is deterministic (OrchMapper), while task internals may use LLM assistance
- Examples: pipeline-codegen's template mode vs llm-assisted mode
- Key insight: the most reliable workflow generation comes from architectures that know *when not to call the LLM*

### §4 — Survey of Existing Coding Agents

A structured comparison of major coding-agent systems as they relate to workflow code generation. For each agent, cover: architecture, tool model, skill/extension support, strengths, and limitations for workflow generation.

#### 4.1 GitHub Copilot / Copilot Chat / Copilot Agent Mode
- Architecture: IDE-integrated, multi-model backend (GPT-4o, Claude, Gemini)
- Agent mode: terminal-integrated, can edit files, run commands
- Strengths: massive adoption, strong code completion, multi-file editing
- Limitations for workflow generation:
  - No explicit intermediate-representation pipeline
  - No target-aware validation (Airflow/Dagster/Prefect-specific checks)
  - Agent mode is generic — no pipeline-domain scaffolding
  - Skills/instructions limited to workspace-level `.github/copilot-instructions.md`

#### 4.2 Claude Code (Anthropic)
- Architecture: terminal-based agent, tool-equipped (read, write, edit, bash, glob, grep, notebook, web search/fetch)
- CLAUDE.md for project-level instructions (conceptually similar to SKILL.md)
- Sub-agents: can spawn sub-agents for parallel work
- Strengths: strong reasoning, good at following complex multi-step instructions, CLAUDE.md as a skill mechanism
- Limitations for workflow generation:
  - No built-in pipeline representation concepts
  - No orchestrator-specific validation
  - Sub-agents share the same tool set; no specialized validation sub-agent

#### 4.3 pi (pi.dev / @earendil-works/pi-coding-agent)
- Architecture: minimal terminal harness, extension-based
- Tool model: read, write, edit, bash (built-in); extensions register custom tools
- Skills: SKILL.md standard (agentskills.io); `/skill:name` invocation
- Extensions: TypeScript modules for custom tools, commands, UI, event handlers
- Pi Packages: shareable bundles of extensions, skills, prompts, themes
- Key features for workflow generation:
  - `--session`, `--fork`, `/tree` for session management and branching
  - `/compact` for context management in long-generation sessions
  - `--tools` / `--exclude-tools` for sandboxing (e.g., read-only review mode)
  - `--thinking` levels for controlling LLM reasoning depth
  - Skills can be composed: PipeSpec skill + OrchSpec skill + codegen skill in one session
- Community packages relevant to workflow generation:
  - `rpiv-mono` (juicesharp): multi-agent orchestration patterns
  - `pi-subagents` (tintinweb): hierarchical sub-agent delegation
  - `@barlevalon/skills?name=code`: code-generation skill collections
- Advantages for workflow gen: skill composability, session branching for iterative refinement, extension-based validators

#### 4.4 OpenCode / OpenCode Zen / OpenCode Go
- Architecture: open-source coding agent, multiple compute tiers
- Strengths: open-source, configurable, supports multiple providers
- Limitations: less mature ecosystem; fewer pipeline-specific integrations

#### 4.5 Cursor Agent
- Architecture: IDE-native agent with multi-model support
- Context: full codebase awareness, `.cursorrules` for project instructions
- Strengths: strong codebase understanding, multi-file operations
- Limitations: IDE-bound (no standalone CLI for batch generation); no pipeline-specific validation

#### 4.6 Windsurf / Codeium
- Architecture: IDE agent with "Cascade" multi-step reasoning
- Strengths: good at multi-step refactoring, context management
- Limitations: primarily IDE-focused; no pipeline-domain tooling

#### 4.7 Aider
- Architecture: terminal-based, git-integrated, map-reduce code editing
- Strengths: strong git integration, good for incremental code changes
- Limitations: edit-focused rather than generation-focused; no pipeline-domain knowledge

#### 4.8 Amazon Q Developer
- Architecture: IDE + CLI agent, AWS-integrated
- Strengths: strong AWS service integration, security scanning
- Limitations: AWS-centric; limited relevance to multi-orchestrator pipeline generation

#### 4.9 Codex CLI (OpenAI)
- Architecture: OpenAI's terminal coding agent, native GPT integration
- Strengths: direct GPT-4o access, strong code generation
- Limitations: OpenAI-only; no pipeline-specific features

### §5 — Comparison Matrix: Coding Agents for Workflow Code Generation

A structured comparison across dimensions relevant to the thesis:

| Dimension | Copilot | Claude Code | pi | OpenCode | Cursor | Aider | Codex CLI |
|-----------|---------|-------------|-----|----------|--------|-------|-----------|
| **Skill/instruction mechanism** | `.github/instructions` | `CLAUDE.md` | `SKILL.md` | Custom | `.cursorrules` | Conventions file | Custom |
| **Skill composability** | Weak (single file) | Weak (single file) | Strong (multiple skills, `/skill:name`) | Medium | Weak | Weak | Weak |
| **Extension/plugin system** | Limited (Extensions) | MCP servers | TypeScript extensions | Plugins | Limited | Limited | No |
| **Multi-agent support** | No | Sub-agents | Via extensions (pi-subagents) | Via config | No | No | No |
| **Session management** | IDE session | Resume | `/session`, `/fork`, `/tree` | Session | IDE session | Git branches | Session |
| **Context compaction** | Auto | Auto | Manual (`/compact`) + auto | Auto | Auto | Auto | Auto |
| **Thinking control** | No | Extended thinking | `/thinking` + `--thinking` | No | No | No | No |
| **Tool sandboxing** | Limited | Limited | `--tools`, `--exclude-tools` | Limited | Limited | Read-only mode | Limited |
| **Pipeline-domain knowledge** | None native | None native | Via skills | None native | None native | None native | None native |
| **Suitable for OPOS pipeline** | Medium | High | **Highest** | Medium | Low | Low | Medium |

### §6 — Skills.md as the Integration Layer

The thesis's core contribution — PipeSpec, OrchSpec, and pipeline-codegen — is packaged as a set of `SKILL.md` files that any Skill-Augmented coding agent can consume. This section explains the design rationale.

#### 6.1 What SKILL.md Provides

Following the [Agent Skills standard](https://agentskills.io):

- **Self-contained reference:** schema definitions, generation rules, validation checklists, common mistakes
- **LLM-facing, not tool-facing:** designed for inclusion in the LLM context window
- **Enforceable via validation tools:** the skill tells the LLM *what to produce*; validation tools (pipespec-validate, opos-validate, artifact verifier) tell it *whether it succeeded*

#### 6.2 The Three OPOS Skills

| Skill | File | Role in the Lifecycle |
|-------|------|----------------------|
| **PipeSpec** | `pipespec/skills.md` | Intent → PipeSpec: extracts task catalogue, topology, integrations, parameters from natural-language pipeline descriptions |
| **OrchSpec (OPOS)** | `opos/skills.md` | PipeSpec → OrchSpec: canonical, orchestrator-agnostic pipeline specification with deterministic compilation rules |
| **pipeline-codegen** | `pipeline-codegen/skills.md` | OrchSpec → Target Code: deterministic mapping + bounded LLM-assisted rendering for Airflow, Prefect, Dagster, Kestra |

#### 6.3 Skill Composition: The Complete Generation Chain

```
User Intent (text/notebook/UI)
    │
    ▼
┌─────────────────────────────┐
│  SKILL: PipeSpec            │  ← LLM extracts structured pipeline design
│  (pipespec/skills.md)       │
└──────────────┬──────────────┘
               │ pipespec.json
               ▼
┌─────────────────────────────┐
│  TOOL: pipespec2opos        │  ← Deterministic compilation
│  (deterministic, no LLM)    │
└──────────────┬──────────────┘
               │ orchspec.yaml
               ▼
┌─────────────────────────────┐
│  SKILL: OrchSpec (OPOS)     │  ← LLM understands canonical structure
│  (opos/skills.md)           │     for target-aware reasoning
└──────────────┬──────────────┘
               │ orchspec.yaml + optional Implementation Spec
               ▼
┌─────────────────────────────┐
│  TOOL: OrchMapper           │  ← Deterministic graph wiring
│  (deterministic mapping)    │
└──────────────┬──────────────┘
               │ Target IR
               ▼
┌─────────────────────────────┐
│  SKILL: pipeline-codegen    │  ← LLM fills task bodies (bounded)
│  (pipeline-codegen/skills)  │     or template mode (deterministic)
└──────────────┬──────────────┘
               │
               ▼
┌─────────────────────────────┐
│  TOOL: orcheval             │  ← Target-aware validation
│  (deterministic checks)     │
└──────────────┬──────────────┘
               │
               ▼
         Deploy-Ready Artifact
```

#### 6.4 How a Coding Agent Consumes These Skills

A single pi session (or equivalent) can load all three skills:

```bash
pi --skill /path/to/pipespec/skills.md \
   --skill /path/to/opos/skills.md \
   --skill /path/to/pipeline-codegen/skills.md \
   "Generate a Prefect workflow for this pipeline description: ..."
```

The agent then:
1. Uses PipeSpec skill to extract structured design
2. Calls `pipespec2opos` (deterministic tool) to normalize
3. Uses OrchSpec knowledge to reason about target requirements
4. Uses pipeline-codegen skill to emit target-specific code
5. Calls validation tools to verify

This is the *operational realization* of the thesis lifecycle in a general-purpose coding agent.

### §7 — Extensions and Custom Tools for Workflow Generation

Beyond skills (which provide LLM-facing knowledge), coding agents can integrate domain tools through extension/plugin systems.

#### 7.1 Required Tools for the OPOS Lifecycle

| Tool | Function | Deterministic? | Where registered |
|------|----------|---------------|-----------------|
| `pipespec-validate` | Validate PipeSpec JSON against schema + semantic rules | Yes | Extension or CLI |
| `pipespec2opos` | Compile PipeSpec to OrchSpec | Yes (deterministic) | Extension or CLI |
| `opos-validate` | Validate OrchSpec YAML (schema + 13 semantic checks) | Yes | Extension or CLI |
| `opos-generate` | Map OrchSpec → Target IR → orchestrator code | Partially (template mode is deterministic) | Extension or CLI |
| `orcheval` | Target-aware validation (syntax, import, platform checks) | Yes | Extension or CLI |

#### 7.2 Extension Patterns

**Pattern A: CLI-as-Tool** — The coding agent calls CLI tools via bash:
- Simplest integration; works with any agent
- Downside: output parsing, less structured error handling

**Pattern B: Registered Custom Tools** — Extensions register tools directly in the agent:
- Example: pi TypeScript extensions registering `pipespec_validate`, `opos_generate`, etc.
- Benefits: structured JSON I/O, proper error codes, session-aware state
- The `pipeline-codegen` Python API is designed for this pattern

**Pattern C: Hosted Service** — Tools run as a local or remote service:
- `pipeline-codegen`'s KB service: provides orchestrator-version knowledge packs
- Benefits: shared state, caching, version management

#### 7.3 Validation Gates as Agent Tools

A critical design decision: validation tools should be **read-only informers**, not auto-fixers. The agent reads the validation report and decides on repair strategy, but the validation tool itself only reports pass/fail. This preserves the thesis boundary between *generation* (LLM) and *acceptance* (deterministic gate).

### §8 — Sub-Agent Architectures for Workflow Generation

How multi-agent patterns can decompose the workflow generation problem:

#### 8.1 Hierarchical Orchestrator + Specialists

```
Orchestrator Agent (high-level coordination)
    │
    ├── Specialist: Intent Analyst (PipeSpec extraction)
    │   └── Loads: pipespec/skills.md
    │   └── Uses: read (descriptions), write (pipespec.json)
    │
    ├── Specialist: Canonical Compiler (deterministic, not LLM)
    │   └── Uses: pipespec2opos tool
    │
    ├── Specialist: Target Renderer (code generation)
    │   └── Loads: pipeline-codegen/skills.md
    │   └── Loads: target-specific KB (version, idioms)
    │   └── Uses: write (target code)
    │
    └── Specialist: Validator (deterministic, not LLM)
        └── Uses: orcheval tool
        └── Returns: pass/fail report
```

#### 8.2 Peer-to-Peer Review Pattern
- Multiple agents generate independently
- A "reviewer" agent compares outputs, cross-validates
- Useful for critical pipelines where consensus matters

#### 8.3 Sequential Pipeline Pattern
- Fixed sequence: extract → normalize → render → validate
- Each stage is a separate agent invocation
- Output of stage N is input to stage N+1 as a *validated contract*
- Matches the thesis lifecycle exactly

#### 8.4 When Multi-Agent Helps (and When It Doesn't)

| Scenario | Single-Agent | Multi-Agent |
|----------|-------------|-------------|
| Simple sequential pipeline | Sufficient | Overhead |
| Complex DAG with many integrations | May lose coherence | Separation of concerns helps |
| Multi-target generation (Airflow + Prefect + Dagster) | Context overflow risk | One specialist per target |
| Iterative repair | Sufficient (with session history) | Overhead unless repair requires different expertise |
| Notebook → pipeline transformation | Sufficient | May help (notebook specialist + code specialist) |

### §9 — Context Management for Long-Generation Sessions

Workflow generation sessions can be long (40 pipelines × 3 targets × iterative repair). Context window management becomes critical.

#### 9.1 The Compaction Problem
- Skills (particularly PipeSpec with full schema) are large in token count
- Multiple pipeline descriptions + generated artifacts consume context
- Compaction must preserve: skill schemas (rules), current pipeline state, validation errors
- Compaction can summarize: previous pipelines, intermediate drafts, verbose logs

#### 9.2 Strategies

| Strategy | Description | Risk |
|----------|-------------|------|
| **Skill caching** | Load skill once, reference by `/skill:name`; agent keeps schema in "working memory" | Skill details may fade after compaction |
| **Pipeline batching** | Process pipelines one at a time; fresh context per pipeline | Loses cross-pipeline patterns |
| **Incremental compaction** | Compact after each pipeline; preserve only current state + skill summaries | Lossy; skill details may degrade |
| **Session branching** | Fork session before each major decision; explore alternatives in branches; merge best result | Requires agent support (`/fork`, `/tree`) |
| **External state** | Write intermediate artifacts to files; agent reads them back when needed | I/O overhead; coordination complexity |

#### 9.3 pi-Specific Features for Context Management
- `/compact [prompt]`: manual compaction with custom instructions
- `/tree`: navigate session history, resume from any point
- `/fork`: create new session from a previous point
- `--thinking` levels: control how much the model reasons (affects token usage)
- These features directly support the iterative workflow-generation process

### §10 — Authority Boundaries and the Generation-Acceptance Split

A core thesis principle: LLMs propose, deterministic tools decide. This section maps that principle onto coding-agent architectures.

#### 10.1 What the Agent Controls
- How to structure the pipeline design (within PipeSpec constraints)
- How to render target code (within pipeline-codegen's bounded augmentation)
- How many repair iterations to attempt
- Which model to use for which sub-task

#### 10.2 What the Validation Tools Control
- Whether a PipeSpec document is schema-valid
- Whether an OrchSpec document is semantically consistent (13 SEM checks)
- Whether generated code compiles/imports on the target platform
- Whether the artifact passes the execution gate

#### 10.3 Enforcement Mechanisms
- **At the skill level:** SKILL.md includes generation checklists that tell the LLM what self-checks to perform before emitting output
- **At the tool level:** validation tools return structured pass/fail with error codes; agent should not proceed past a red gate
- **At the extension level:** extensions can intercept tool calls and enforce policy (e.g., "never write to a file without prior validation")
- **At the session level:** branching allows exploring risky generation paths without corrupting the main line

### §11 — Integration with the OPOS Ecosystem: A Complete Example

A detailed walkthrough showing how a coding agent (pi) uses the three OPOS skills + tools to generate a workflow:

**Scenario:** User provides a natural-language description of a climate data fusion pipeline. Target: Airflow 2.8.

**Step 1 — Load Skills:**
```bash
pi --skill /path/to/pipespec/skills.md \
   --skill /path/to/opos/skills.md \
   --skill /path/to/pipeline-codegen/skills.md
```

**Step 2 — PipeSpec Extraction:**
The agent reads the description, applies the PipeSpec skill, and produces `climate_fusion.pipespec.json`. The validation tool confirms schema validity.

**Step 3 — Canonical Normalization:**
The `pipespec2opos` tool deterministically converts `climate_fusion.pipespec.json` → `climate_fusion.opos.yaml`. Semantic validation confirms no errors (all 13 SEM checks pass).

**Step 4 — Target Code Generation:**
The agent uses the pipeline-codegen skill to generate Airflow code. Template mode handles graph wiring; LLM-assisted mode fills task bodies where needed. Output: `climate_fusion_dag.py`.

**Step 5 — Validation:**
`orcheval` checks: syntax (AST parse passes), import resolution (all imports resolve), platform compliance (no DAG-level errors), dry-run simulation (tasks registered correctly). All checks pass.

**Step 6 — Artifact Record:**
The agent writes the complete artifact bundle (PipeSpec, OrchSpec, target code, validation report) to a versioned output directory.

This complete example demonstrates the thesis lifecycle operating inside a general-purpose coding agent.

### §12 — Limitations and Future Directions

#### 12.1 Current Limitations
- Skills are only as good as their schema coverage; edge cases in pipeline design may not be captured
- Multi-agent architectures add coordination complexity; simpler single-agent + skills may be more reliable for many cases
- Context window limits constrain how many pipelines can be processed in one session
- Coding agents evolve rapidly; any survey ages quickly
- Validation tools are target-specific; adding a new orchestrator requires new validation logic

#### 12.2 Future Directions
- **Self-improving skills:** agents that update SKILL.md based on generation experience
- **Orchestrator-version-aware KB:** automatic backfill of KB entries when new orchestrator versions release
- **Cross-agent benchmark:** standard evaluation suite for coding agents on workflow generation tasks
- **Skill marketplace:** shared registry of pipeline-domain skills (PipeSpec, OrchSpec, orchestrator-specific codegen skills)
- **Agentic repair with skill guidance:** skills that not only guide generation but also guide repair from validation failures

### §13 — Chapter Summary

Recap of key messages:
1. Coding agents are the infrastructure on which the thesis lifecycle runs; understanding their architecture is essential to deploying the lifecycle in practice
2. The skill-augmented pattern (SKILL.md) is the most natural integration point for pipeline-domain knowledge
3. The OPOS skill suite (PipeSpec, OrchSpec, pipeline-codegen) realizes the thesis lifecycle as agent-consumable references
4. Validation tools, registered as extensions or CLI tools, enforce the generation-acceptance boundary
5. Multi-agent and sub-agent architectures offer separation of concerns for complex workflow generation but add coordination overhead
6. Context management (compaction, branching, external state) is essential for multi-pipeline generation sessions
7. The authoritative boundary — LLMs propose, deterministic tools decide — remains the central architectural principle

---

## 4. Figures and Tables

### Figures (recommended)

| # | Figure | Content |
|---|--------|---------|
| 1 | Coding agent architectural patterns | Diagram showing Single-Agent, Skill-Augmented, Multi-Agent, Extension-Based, and Hybrid patterns |
| 2 | Comparison radar chart | Multi-dimensional comparison of coding agents for workflow generation |
| 3 | OPOS skill composition chain | The complete "Intent → pipespec → orchspec → target code → validated artifact" pipeline showing where skills vs tools apply |
| 4 | Sub-agent architecture for workflow generation | Hierarchical orchestrator + specialists diagram |
| 5 | Complete walkthrough example | Step-by-step illustration of pi + OPOS skills generating an Airflow DAG |
| 6 | Authority boundary diagram | Visual showing what the LLM controls vs what deterministic tools control |
| 7 | Context management strategies | Diagram comparing compaction, branching, and external state approaches |

### Tables (recommended)

| # | Table | Content |
|---|-------|---------|
| 1 | Coding agents at a glance | Quick-reference table of major agents with architecture type, skill support, and workflow-generation suitability |
| 2 | Detailed comparison matrix | Full feature matrix across 8+ dimensions for 7+ agents |
| 3 | OPOS skill inventory | The three skills with their role, input, output, and determinism level |
| 4 | Required tools for the OPOS lifecycle | Tools with their function, determinism, and integration pattern |
| 5 | Skill composition: knowledge vs enforcement | What each skill provides as LLM-facing knowledge vs what validation tools enforce |
| 6 | Multi-agent patterns comparison | When each pattern helps and when it adds overhead |
| 7 | Context management strategies | Comparison of approaches with token efficiency and risk assessment |

---

## 5. Integration Checklist

Before finalizing this chapter, verify consistency with:

- [ ] **Ch03 §3.15** ("Methodological Role of Agentic and Tool-Augmented Assistance"): The companion chapter should expand, not contradict, the methodological framing
- [ ] **Ch04** (Toolbox): The skills and tools described here should match the component table and maturity classification in Ch04
- [ ] **Ch06 §6.13** ("Tool Use, Modular Prompting, and Agentic Assistance in the Method"): The companion chapter provides the architectural depth that Ch06 summarizes
- [ ] **Ch10** (Agentic Workflow Generation): The companion chapter should cross-reference Ch10's experimental results to ground architectural claims in evidence
- [ ] **Ch11** (Failure & Repair): Authority boundaries and escalation logic in Ch11 should be consistent with this chapter's discussion of agent architecture
- [ ] **Terminology:** Use preferred terminology consistently: "pipeline design," "workflow artifact," "target-aware admissibility," "representation-mediated workflow generation"
- [ ] **Cross-references:** Add `\label{ch:agentic-coding}` and reference from Ch03, Ch04, Ch06, Ch10, Ch11 as appropriate

---

## 6. Research and Review Tasks

Before drafting the chapter text:

### Literature/Web Review
- [ ] Review current capabilities of each coding agent (they evolve fast)
- [ ] Check pi packages ecosystem: what new packages exist for code generation, workflow generation, or skill management
- [ ] Review the Agent Skills standard (agentskills.io) for any updates
- [ ] Check if any coding agent has developed native pipeline-generation features
- [ ] Review recent papers/blog posts on multi-agent architectures for code generation
- [ ] Check for existing benchmarks comparing coding agents on structured generation tasks

### Tool Verification
- [ ] Verify that all three OPOS skills (pipespec, opos, pipeline-codegen) compile and work with current pi
- [ ] Test the complete skill composition chain end-to-end with at least one pipeline
- [ ] Document which specific pi extensions/packages are needed for the walkthrough example
- [ ] Verify the KB service integration for pipeline-codegen

### Thesis Consistency
- [ ] Cross-check all terminology with the revision plan's preferred wording
- [ ] Ensure all chapter cross-references use stable labels
- [ ] Verify that all claims about the OPOS lifecycle match the current implementation

---

## 7. Drafting Sequence

Recommended order for writing:

1. **§2 (What is Agentic Coding?) + §3 (Design Patterns)** — Foundational definitions and taxonomy
2. **§6 (Skills.md as Integration Layer)** — The core thesis-relevant contribution
3. **§11 (Complete Example)** — Concrete walkthrough that ties everything together
4. **§4–§5 (Survey + Comparison)** — The review of existing agents
5. **§7–§9 (Extensions, Sub-Agents, Context)** — Advanced architectural topics
6. **§10 (Authority Boundaries)** — Ties back to thesis principles
7. **§1 (Purpose) + §13 (Summary)** — Write last, once content is stable

---

## 8. File Location

Recommended path:
```
/Users/abubakarialidu/Desktop/Plan for thesis/ChX_Agentic_Coding_for_Workflow_Generation.tex
```

Include in `main.tex` in the companion-chapter section (after ChX C):
```latex
\input{ChX_Agentic_Coding_for_Workflow_Generation.tex}
```

Follow the same tcolorbox/card styling as the existing companion chapters for visual consistency with the thesis outline.

---

*End of Blueprint*
