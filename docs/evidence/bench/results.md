| dataset | variant | runs | total (s) | rows/s | peak mem, postgres+etl (MiB) | avg CPU, postgres+etl (%) | db size (MiB) | volume (MiB) |
|---|---|---|---|---|---|---|---|---|
| dev | baseline | 3 | 16.1 (16.1-19) | 658 (557-658) | 144 (137-151) | 97 (79-104) | 23.7 (23.7-23.7) | 2660 (2628-2708) |
| standard | baseline | 3 | 311.7 (292.1-313.6) | 3391 (3370-3618) | 474 (466-480) | 109 (109-116) | 1144.2 (1141.4-1147.5) | 2240 (2238-2244) |
| standard | work_mem64 | 3 | 320.2 (279.9-321.1) | 3301 (3292-3776) | 594 (585-596) | 110 (110-115) | 1138.7 (1138.6-1139.1) | 2235 (2235-2235) |

Cells are median (min-max). CPU: 100 = one core. Stage times come from the FIRST successful attempt in ops.pipeline_run (raw.csv).
