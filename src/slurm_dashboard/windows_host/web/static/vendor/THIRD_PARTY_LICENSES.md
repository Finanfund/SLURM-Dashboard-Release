# Vendored Frontend Assets

These files are stored locally so the dashboard can load without public CDN
access. Upstream license texts are preserved beside each package.

## Bootstrap 5.3.3

- Source: https://github.com/twbs/bootstrap/releases/tag/v5.3.3
- License: MIT (`bootstrap/5.3.3/LICENSE`)
- `bootstrap.min.css`: `3c8f27e6009ccfd710a905e6dcf12d0ee3c6f2ac7da05b0572d3e0d12e736fc8`
- `bootstrap.bundle.min.js`: `0833b2e9c3a26c258476c46266e6877fc75218625162e0460be9a3a098a61c6c`

## Bootstrap Icons 1.11.3

- Source: https://github.com/twbs/icons/releases/tag/v1.11.3
- License: MIT (`bootstrap-icons/1.11.3/LICENSE`)
- `bootstrap-icons.min.css`: `f643d6fe7e679f9de3e16311600c5ef5cd6b098f7a3a8828fcc29255d2b33e62`
- `bootstrap-icons.woff2`: `476adf42b40325098fcfa8b36ab3e769186bb4f6ce6a249753e2e1a9c22bf99e`
- `bootstrap-icons.woff`: `bb1de989b83970f6f4e54de1cd974c5cba55b73582da5e1b225a6d0edf029483`

## Apache ECharts 5.5.0

- Source: https://github.com/apache/echarts/releases/tag/5.5.0
- License: Apache-2.0 (`echarts/5.5.0/LICENSE`)
- `echarts.min.js`: `42f8329d989b6f6539dd2b15bbdf0d82025762ac112fbb60dc57b27d7bcf3946`

## markdown-it 14.3.0

- Source: https://github.com/markdown-it/markdown-it/releases/tag/14.3.0
- License: MIT (`markdown-it/14.3.0/LICENSE`)
- `markdown-it.min.js`: `70fe17bd06c7fa819f03a1ed10957904318103624198845dc893b309bf495e28`

## DOMPurify 3.4.7

- Source: https://github.com/cure53/DOMPurify/releases/tag/3.4.7
- License: Apache-2.0 or MPL-2.0 (`dompurify/3.4.7/LICENSE`)
- `purify.min.js`: `f84e522876a6cfadecb89c173356409acec39f580c69018559c9a50e96299b0c`

## KaTeX 0.17.0

- Source: https://github.com/KaTeX/KaTeX/releases/tag/v0.17.0
- License: MIT (`katex/0.17.0/LICENSE`)
- `katex.min.js`: `45fbe318fea878fdc0a111913dc1f87894b2c439360d0228c086ef313f213efc`
- `auto-render.min.js`: `e5372d199bcdae8b4de71d0f7ceba72a4ba12774a27c60a6f1f77d03b3228ee4`
- `katex.min.css`: `a34ad8fc188e8f5a3af7ceaa2a58d7210c6c9171335a15bff2b48ebcd6a6f5b0`
- The selection expansion and TeX replacement in `js/markdown_preview.js` are
  adapted from the MIT-licensed [Copy-tex extension](https://github.com/KaTeX/KaTeX/tree/v0.17.0/contrib/copy-tex).
  The original copyright and license are retained in `katex/0.17.0/LICENSE`.
  The dashboard scopes copying to rendered previews, keeps the original Markdown
  delimiters and live selection, and copies source in both plain-text and HTML formats.

## PrismJS 1.30.0

- Source: https://github.com/PrismJS/prism/releases/tag/v1.30.0
- License: MIT (`prismjs/1.30.0/LICENSE`)
- Components are loaded lazily; only the grammars required by the dashboard are vendored.
- `prism-core.min.js`: `6caad316dd991f24f8004e0b9c19c055cb5829ff65e973fbee406f96d81b8e7e`
- `prism-markup.min.js`: `879fc9d256c352d980e053857fa707330853b8bfb67ce284ea661a24dec5756e`
- `prism-clike.min.js`: `c76ba4e240932bdc75546be30e550f5ba5e13815ff71511c76e9e27ac3072444`
- `prism-css.min.js`: `8c9760dba7f26ea842016919544dd9b73a78a36d5b07a1e9842c333ed18ab6ae`
- `prism-javascript.min.js`: `0345ea83e12b7b974e953c79a64dea35a40308309449db70b82020fb688ac321`
- `prism-bash.min.js`: `6260814110e5182f2956e3bd257429548d9dbf2a9b66a63719b26cf9fac966a7`
- `prism-python.min.js`: `ed4385685bcf2d4935c8dbbab4bde16603da1329e092d2bf36c3dadd67e9a85c`
- `prism-json.min.js`: `956d86baa5ae7ec4106758f354ac2d140bdcd7fc103dece02f73ed12b8d663e4`
- `prism-markdown.min.js`: `9f1166a087d9a9ffb3a833f2bccbe00920b55b41ade02a0b3054b7ab5fbc70ea`
- `prism-tomorrow.min.css`: `1b15fe2971998a048aebb60f26f6eed76122071db9ef3b995abd003224f52a98`

## Ace Builds 1.44.0

- Source: https://www.npmjs.com/package/ace-builds/v/1.44.0
- Upstream: https://github.com/ajaxorg/ace-builds/tree/v1.44.0
- License: BSD-3-Clause (`ace/1.44.0/LICENSE`)
- The npm tarball was verified against the official npm registry integrity value
  `sha512-PFNMSYqFdEUkul2Ntud0HvA09AgY+F1ag0UYdpMH60wNI/qOA8cB8tlTgoALMEwIdUPJK2CjrIQ7OnbiSS/ugQ==`.
- Only the direct-static `src-min-noconflict` core, selected modes, and one dark theme are vendored.
- `ace.js`: `072d13e53d11e2ceccfffe1a0fa7f15cf69c5435d897df53d98c71be1c4a2e7f`
- `theme-tomorrow_night_blue.js`: `3fde490a0b9a94737983567453db94a37ed3ecf2308432d770ae4f132394228e`
- `mode-sh.js`: `0812522a4816737d29a89b601db7f8d603ad1809fd34cd25a31f00d3b731aa54`
- `mode-python.js`: `88eba07c61f5168ebef54323f6e2d31f7e129c05954ea6aa5a3b0a04a2b03aad`
- `mode-json.js`: `010feab73fd75cfcdee30cdc71bdcc868e4f914465a59a7141c5ee4983a8afec`
- `mode-javascript.js`: `85dd763f0290c66e78172693491462d0a426f4457e87f540f92fbd3f36cdf102`
- `mode-css.js`: `cb6877f5c394feb9dc7647edb862b89634b0c3eaa1e26c97499c446035ae6d34`
- `mode-html.js`: `71be5cf5d27f53975593cc3a014779c90413de1872473556c06fcba14eb52023`
- `mode-markdown.js`: `7492ad87ce3e6018f45fd79d8f20f782b3b5acbd9b603b3ad6be62fa0d35dac9`
- `mode-yaml.js`: `24faa242ac5085656ff0b9fe283edc8d8565c2ad84f5a824b5868eb5a7ca5cb3`
- `mode-text.js`: `075a664f8a886a947294bb56ae32b8a9908bf8716f600ec2710213c60db5de19`
- `LICENSE`: `850f545c5254e8c08204edb2a6d50bbb72727c38a82982c17a84bebf6064cdf8`
