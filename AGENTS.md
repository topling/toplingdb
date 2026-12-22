# Formatting

- Keep each single statement on one line when the complete line, including indentation, fits within 100 columns. This includes calls, declarations, assignments, returns, and `if` / `while` / `for` headers; do not collapse block bodies.
- If that line would exceed 100 columns, wrap it to 80 columns per line, including indentation. Preserve the surrounding continuation-indent style.
- Format only uncommitted added or modified code. Preserve untouched existing code; do not run whole-file formatting.

# Code style

- Logical locality matters: keep a check, an error handler, or a state update
  next to where its input is produced; avoid long-range variables and
  unnecessary nesting.
