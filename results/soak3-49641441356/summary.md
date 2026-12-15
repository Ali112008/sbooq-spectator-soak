# Spectator chat multi-hour soak

180 minutes, 100 peak streams, 21379 messages published, 2256 admitted sessions.

- memory: first hour {"min":68,"max":78,"avg":77}, last hour {"min":84,"max":85,"avg":84}, peak 85 MiB
- event-loop lag: first hour {"min":0,"max":226,"avg":6}, last hour {"min":1,"max":381,"avg":7}, peak 381 ms
- store size: first hour {"min":4096,"max":61440,"avg":61099}, last hour {"min":61440,"max":61440,"avg":61440}, peak 61440 bytes, final 61440 bytes

## Checks

- PASS 100 spectators admitted — 98 normal, 2 stalled
- PASS extra admissions refused at the cap — 429,429,429,429,429,429,429,429,429,429,429,429,429,429,429,429,429,429,429,429,429,429,429,429,429
- PASS renewal wave at 480s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 960s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 1440s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 1920s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 2400s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 2880s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 3360s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 3840s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 4320s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 4800s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 5280s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 5760s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 6240s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 6720s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 7200s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 7680s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 8160s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 8640s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 9120s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 9600s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 10080s re-admitted every spectator — 98/98 renewed
- PASS renewal wave at 10560s re-admitted every spectator — 98/98 renewed
- PASS chat still serving at the end of the run — live 98, last write 201
- PASS every connected spectator received every message published since it connected — 98/98 exact, published 21379
- PASS the run carried load for its whole length — 21379 published, at least 8640 needed
- PASS stalled transport dropped by the backlog cap — 2/2
- PASS no sample is missing — 720 complete of 720 expected
- PASS store stayed bounded by retention — final 61440 bytes, growth after the first hour 0 bytes, cap 8 MiB
- PASS shutdown ended every live stream — 98/98
- PASS shutdown rejected new connections — expect 503
- PASS shutdown rejected new writes — expect 503

## Five-minute trend

- t+5 min: rss 69-75 MiB, lag max 3 ms, store 36864-61440 B, live 98, short spectators 0, published 594
- t+10 min: rss 75-78 MiB, lag max 226 ms, store 61440-61440 B, live 98, short spectators 0, published 1185
- t+15 min: rss 78-78 MiB, lag max 144 ms, store 61440-61440 B, live 98, short spectators 0, published 1777
- t+20 min: rss 74-78 MiB, lag max 17 ms, store 61440-61440 B, live 98, short spectators 0, published 2371
- t+25 min: rss 75-77 MiB, lag max 136 ms, store 61440-61440 B, live 98, short spectators 0, published 2962
- t+30 min: rss 77-78 MiB, lag max 2 ms, store 61440-61440 B, live 98, short spectators 0, published 3558
- t+35 min: rss 78-78 MiB, lag max 51 ms, store 61440-61440 B, live 98, short spectators 0, published 4151
- t+40 min: rss 78-78 MiB, lag max 20 ms, store 61440-61440 B, live 88, short spectators 0, published 4747
- t+45 min: rss 78-78 MiB, lag max 60 ms, store 61440-61440 B, live 98, short spectators 0, published 5341
- t+50 min: rss 78-78 MiB, lag max 111 ms, store 61440-61440 B, live 98, short spectators 0, published 5935
- t+55 min: rss 78-78 MiB, lag max 164 ms, store 61440-61440 B, live 98, short spectators 0, published 6527
- t+60 min: rss 78-78 MiB, lag max 2 ms, store 61440-61440 B, live 98, short spectators 0, published 7123
- t+65 min: rss 78-79 MiB, lag max 2 ms, store 61440-61440 B, live 98, short spectators 0, published 7720
- t+70 min: rss 79-79 MiB, lag max 14 ms, store 61440-61440 B, live 98, short spectators 0, published 8316
- t+75 min: rss 79-79 MiB, lag max 64 ms, store 61440-61440 B, live 98, short spectators 0, published 8907
- t+80 min: rss 79-79 MiB, lag max 211 ms, store 61440-61440 B, live 98, short spectators 0, published 9500
- t+85 min: rss 84-84 MiB, lag max 2 ms, store 61440-61440 B, live 98, short spectators 0, published 10095
- t+90 min: rss 84-85 MiB, lag max 179 ms, store 61440-61440 B, live 98, short spectators 0, published 10688
- t+95 min: rss 84-85 MiB, lag max 11 ms, store 61440-61440 B, live 98, short spectators 0, published 11282
- t+100 min: rss 84-84 MiB, lag max 2 ms, store 61440-61440 B, live 98, short spectators 0, published 11879
- t+105 min: rss 84-85 MiB, lag max 3 ms, store 61440-61440 B, live 98, short spectators 0, published 12474
- t+110 min: rss 84-85 MiB, lag max 94 ms, store 61440-61440 B, live 98, short spectators 0, published 13069
- t+115 min: rss 84-84 MiB, lag max 119 ms, store 61440-61440 B, live 98, short spectators 0, published 13664
- t+120 min: rss 84-84 MiB, lag max 2 ms, store 61440-61440 B, live 98, short spectators 0, published 14260
- t+125 min: rss 84-84 MiB, lag max 381 ms, store 61440-61440 B, live 98, short spectators 0, published 14852
- t+130 min: rss 84-84 MiB, lag max 7 ms, store 61440-61440 B, live 98, short spectators 0, published 15445
- t+135 min: rss 84-85 MiB, lag max 84 ms, store 61440-61440 B, live 98, short spectators 0, published 16040
- t+140 min: rss 85-85 MiB, lag max 2 ms, store 61440-61440 B, live 98, short spectators 0, published 16633
- t+145 min: rss 85-85 MiB, lag max 105 ms, store 61440-61440 B, live 98, short spectators 0, published 17227
- t+150 min: rss 85-85 MiB, lag max 97 ms, store 61440-61440 B, live 98, short spectators 0, published 17820
- t+155 min: rss 85-85 MiB, lag max 61 ms, store 61440-61440 B, live 98, short spectators 0, published 18411
- t+160 min: rss 85-85 MiB, lag max 88 ms, store 61440-61440 B, live 88, short spectators 0, published 19006
- t+165 min: rss 84-84 MiB, lag max 3 ms, store 61440-61440 B, live 98, short spectators 0, published 19602
- t+170 min: rss 84-84 MiB, lag max 15 ms, store 61440-61440 B, live 98, short spectators 0, published 20196
- t+175 min: rss 84-84 MiB, lag max 105 ms, store 61440-61440 B, live 98, short spectators 0, published 20791
