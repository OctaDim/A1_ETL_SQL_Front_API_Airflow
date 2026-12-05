# Building the illustrated guide

[layout.en.html](layout.en.html) is the English print layout. Open it locally with the adjacent [image directory](../readme-images) in place. Each A4 page is a section with a unique ID. Use that ID for table-of-contents links and keep each caption with its figure. Page numbers are automatic.

With the frontend dependencies and Playwright Chromium installed, run this from the repository root:

```sh
node docs/readme-pdf/build.mjs
```

Set `CHROMIUM_EXECUTABLE` to use a local Chromium executable. The build waits for fonts and images, checks content against the footer on each page, and writes identical PDFs to [README.pdf](../../README.pdf) and [README_ENG.pdf](../../README_ENG.pdf).

For a manual preview, print from Chromium with A4 paper, no margins, 100% scale, background graphics enabled and browser headers and footers disabled.

The original Russian edition is [README_RU.pdf](../../README_RU.pdf). Its self-contained [layout.html](layout.html) is available for reference.
