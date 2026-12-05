# Building the Phase 2 report

`docs/phase2/104_phase2_report.md` is the source of the submitted report.

```
cd docs/phase2/build
npm install docx                     # once
python3 figs.py                      # redraws the diagrams into ../figs (needs matplotlib)
node build_docx.js ../104_phase2_report.md ../104_phase2_report.docx
./to_pdf.sh ../104_phase2_report.docx ../104_phase2_report.pdf   # macOS, exports through Pages
```

The result figures in `../figs/fig14_*.png` are copies of the committed summaries under `results/summary/`.
