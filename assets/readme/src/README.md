# README diagrams

`gen_k7.py` writes `arch`, `life` and `xnode` as HTML pages, using
`common.py`. `shot3.js` renders each page to a dark and a light PNG:

```bash
python3 gen_k7.py
for n in arch life xnode; do node shot3.js "$PWD/$n" "#$n" $n; cp $n/$n-*.png ..; done
```
