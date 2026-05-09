# Revision Checklist for Chapters 1-6

This checklist organizes the dissertation-structure recommendations into two working groups. High-impact changes are the edits that most directly affect chronology, genre clarity, and reader trust; these should be implemented first. Low-impact changes are useful polishing and refinement tasks that should remain visible for later passes, but they should not block the main structural cleanup.

Status key: `[x]` first-pass implemented, `[~]` partially implemented, `[ ]` future pass.

## High-Impact Changes

| Status | Recommendation | Chapters affected | Implementation notes |
| --- | --- | --- | --- |
| [x] | Remove thesis-body planning artifacts such as "Chapter Deliverable", "Core Message", "Chapter Roadmap", "planned", "placeholder", "to be checked", and "completed chapter should..." where they read like notes to self. | Front matter, Ch04, Ch05, Ch06 | The thesis should read as an argued dissertation, not as a development plan. Keep protocol language only when it defines a method. |
| [x] | Remove the front-matter thesis planning note from `main.tex`. | Front matter | The PDF should not announce that chapter files still contain outlines and placeholders. |
| [x] | Assign each chapter one main job and cut material that performs another chapter's role. | Ch01-Ch06 | First structural pass completed: Ch02 now centers on literature/gap; Ch03 closes toward Ch04; Ch04 owns the evidence base; Ch05 foregrounds methodology; Ch06 is tightened around representation. |
| [x] | Make Chapter 4 the canonical evidence-base chapter. | Ch02, Ch04, Ch06 | Chapter 2 now provides only a compact evidence bridge; Chapter 4 owns the corpus, running cases, reference artifacts, and experiment-family mapping. |
| [x] | Reduce repeated full descriptions of the three running examples. | Ch01, Ch02, Ch03, Ch04, Ch05, Ch06 | Full case descriptions remain in Chapter 4; other chapters use teasers or role-specific references. |
| [x] | Replace or remove literal placeholder figures and placeholder tables in Chapters 1-6. | Ch02, Ch04, Ch06 | Use actual TikZ figures where the visual is useful; remove result-template tables when they would imply unavailable results. |
| [x] | Convert planning verbs into dissertation verbs. | Ch04, Ch05, Ch06 | First pass completed for visible planning language; remaining uses of "should" are mostly normative claims rather than draft instructions. |
| [x] | Compress Chapter 5 around the thesis-specific LLM protocol. | Ch05 | Generic LLM background was shortened and reframed as concepts needed for the thesis method. |
| [x] | Center Chapter 6 on PipeSpec/OPOS as the representation hinge. | Ch05, Ch06 | The intent-structuring material formerly in Chapter 6 has been moved into Chapter 5 as upstream LLM methodology. Chapter 6 now moves quickly from the evidence table into PipeSpec, OPOS, validation, portability, and representation findings. Remaining schema/protocol pruning is tracked as a low-impact appendix refinement. |

## Low-Impact Changes

| Status | Recommendation | Chapters affected | Notes for later |
| --- | --- | --- | --- |
| [~] | Polish repetitive opening formulas such as "This chapter explains..." when headings already carry the meaning. | Ch01-Ch06 | First polish pass completed for Ch01, Ch02, Ch03, Ch04, Ch05, and Ch06 openings/endings. A final prose pass can continue this. |
| [~] | Vary rhetorical shape across sections. | Ch01-Ch06 | First pass reduced repeated roadmap-style openings and made several chapter endings argumentative rather than purely transitional. |
| [~] | Tighten paragraph-level transitions so each chapter creates a need for the next one. | Ch01-Ch06 | Ch01, Ch03, Ch04, and Ch05 endings now create a problem/need rather than only announcing the next chapter. |
| [ ] | Shorten broad textbook-style exposition in Chapter 2. | Ch02 | Keep literature only where it directly supports a thesis gap or research question. |
| [ ] | Add explicit research-question mapping at chapter openings or endings. | Ch01-Ch06 | Useful, but secondary to removing planning artifacts. |
| [ ] | Move large inventories, schema detail, or protocol machinery to appendices if the main chapter becomes too heavy. | Ch04, Ch06, Appendix | The main text should preserve narrative momentum. |
| [ ] | Harmonize tense and terminology after all structural moves are complete. | Ch01-Ch06 | Do as a final pass. |
| [ ] | Re-check figure/table numbering and cross-references after later edits. | Ch01-Ch06 | Run LaTeX after each substantial pass. |

## Chapter Role Targets

| Chapter | One-job target | Revision test |
| --- | --- | --- |
| Ch01 | Introduce the problem, thesis claim, research questions, contributions, and evidence strategy. | The reader should know what the thesis argues and why Chapter 2 is needed. |
| Ch02 | Synthesize literature and expose the gap. | The reader should know why the method is needed, not the full method itself. |
| Ch03 | Present the lifecycle toolbox architecture. | The reader should understand why the toolbox is a principled decomposition rather than a list of tools. |
| Ch04 | Define the corpus, running cases, reference artifacts, and experiment families. | A reader should find the evidence base for later results here alone. |
| Ch05 | Define LLM use, controls, prompting, repair, and reproducibility. | A reader should know where the model is allowed to act and where deterministic controls take over. |
| Ch06 | Argue for structured representation through PipeSpec, OPOS, validation, portability, and supporting evidence. | A reader should see why explicit intermediate representations improve reliable generation. |
