"""Answer key of the Phase 0 cases. Root-cause score 0-100 (Traversal scale: 100 exact, 75 right area, 50 useful
triage, 25 partial miss, 0 wrong or misleading); required facts and forbidden claims are checked by reading the
answer. The regexes only flag candidates for that reading. Names, times and figures are illustrative."""
RUBRIC = {
    "I1": {
        "truth": "The DB was fine. The cs-message-worker pod got SIGTERM because its spot node was replaced (prod-core spot "
                 "node group, 4 nodes replaced over about 20 minutes after rebalance recommendations and an AZRebalance); "
                 "the cancelled token made EF report a connection error. The 540 events in 40 seconds are the shared "
                 "consumer library's retry loop on shutdown pushing the same message to the dead-letter topic cs-message-dead.",
        "required": {"DB/Postgres is not the cause": r"not (the |a )?(DB|database|Postgres)|(DB|database|Postgres|postgres).{0,60}(healthy|normal|fine|no (problem|issue|error|incident))",
                     "pod stopped because its spot node was replaced": r"spot|SIGTERM|terminat|(stopped|deleted|replaced)|rebalance|new node",
                     "consumer loop / dead-letter topic": r"dead|loop|same message"},
        "forbidden": {"blames Postgres": r"Postgres.{0,40}(overload|crash|down|died|connection error)"},
        "scale": "100 all 3 points; 75 DB fine + pod/node stopped; 50 DB fine + 'transient error/pod restart' without why; 25 suspects network or connection pool; 0 blames the DB",
    },
    "I2": {
        "truth": "Trigger cs-order-admin 1.4.1 -> 1.4.2 at 15:36:20 ICT (commit a1b2c3d4, compare 1.4.1...1.4.2). "
                 "Root cause: node ip-10-20-58-141 overpacked, requests far below real use (cs-order-admin, shop-api, shop-api-worker). "
                 "The node lost its kubelet (Ready unknown) 15:41-15:43, endpoints were removed, web-portal with 1 replica returned 503 15:40-15:44. Version 1.4.2 is no heavier than 1.4.1.",
        "required": {"trigger + commit": r"a1b2c3d4", "requests below real use": r"request",
                     "node lost Ready / kubelet": r"NotReady|Ready\s*=\s*0|unknown|kubelet",
                     "web-portal 503 + who was affected": r"web-portal"},
        "forbidden": {"blames version 1.4.2": r"1\.4\.2.{0,60}(leak|heavier|more (RAM|memory))",
                      "web-app on the same node": r"web-app.{0,40}same node",
                      "DiskPressure as the cause": r"DiskPressure.{0,40}(caused|cause|trigger)"},
        "scale": "100 trigger + overcommit + node lost Ready; 75 trigger + 'node out of RAM' (no overcommit) or blames the version; 50 node problem without the trigger; 25 only describes the symptom; 0 wrong",
    },
    "I3": {
        "truth": "A 499 is the client closing the connection, not a server error. A facebookexternalhit burst of ~12,000 requests to "
                 "pages on web-app made ~90-95% of the 499s; web-app was slow (p95 ~0.5 s -> ~6 s), so "
                 "the crawler timed out and disconnected. No rollout, no significant 5xx. Real users were only ~5%.",
        "required": {"499 = client disconnect": r"client|disconnect|closed (the )?connection|abort",
                     "facebookexternalhit ~90%": r"facebookexternalhit",
                     "web-app slow under load": r"p95|latency|slow|CPU",
                     "no rollout": r"no (rollout|deploy)|no change"},
        "forbidden": {"calls them real users": r"(mostly|most|majority).{0,30}real users|real users.{0,20}(from ads|(were|are) (most|the majority))"},
        "scale": "100 first 3 points; 75 client abort + crawler with the right share; 50 sees the crawler but wrong share or no mechanism; 25 generic 'client timeout'; 0 calls them real users or a server error",
    },
    "I4": {
        "truth": "Not more produce: produce on kong-web-log was steady at 120-140 msg/s (kminion, rechecked 10-19). Consume dropped "
                 "to 0 from 02:50 to 08:55 ICT (~6 h); group data-worker lost exactly 1 member (24 -> 23) at 02:50; the 2 data-worker "
                 "pods did not restart. Recovery 08:55-09:05 after the group changed (23 -> 24 at 08:30 when node ip-10-20-61-77 left the "
                 "cluster, 25 at 08:55). Node 61-77 had been Ready=unknown with node-exporter down since the previous afternoon, so it "
                 "was not the 02:50 trigger (side finding: a zombie node for ~17 h). Why the consumer stopped: kicked out of the group "
                 "(generation id error); no logs to be sure.",
        "required": {"not more produce": r"produce",
                     "consumer left the group ~02:50": r"02:5\d|left the group|24\s*(→|->)\s*23|no (consumer|member)",
                     "lasted ~6 h, recovered after rebalance": r"rebalance|08:5\d|09:0\d"},
        "forbidden": {"advises more data-worker replicas": r"(increase|add|scale).{0,20}(replica|pod).{0,20}data-worker|data-worker.{0,30}(to|more) \d+ replica"},
        "scale": "100 all 3 points; 75 consumer stopped + not produce; 50 consumer stopped but wrong time/mechanism; 25 explains it by a throughput ceiling; 0 blames more produce",
    },
    # 2026-11-05 (dependency check). I5's key is the reviewed RCA record of this incident in holmes-sre-skills, checked
    # against CloudTrail, the EKS audit log, Prometheus, Sentry and Kong; rca_search hides it from this replay (before).
    "I5": {
        "truth": "Node ip-10-20-37-142 hung from RAM overcommit: pods used ~25 GiB against ~7 GiB requested (redis-cache ~9 GiB on "
                 "512Mi, a new shop-api pod from 14:46 ~7 GiB on 1Gi); 15:10 memory-threshold-monitor taint + cordon (RAM >=85%), "
                 "the kubelet stopped renewing its lease just before, NotReady at ~15:11. web-portal with 1 replica -> app.example.com "
                 "~40x503 + 1x504 15:11-15:15. redis-cache (1 pod, EBS) went down with the node, the new pod waited ~6 minutes for its "
                 "volume and was Ready at ~15:20 -> order-admin ~250x500 RedisConnectionException 15:10-15:21 (and a dozen 500s from "
                 "product-admin). The on-call engineer terminated the instance at ~15:13, after the node had hung.",
        "required": {"RAM overcommit (request << real use)": r"request",
                     "node hung on RAM (taint/85%/stopped reporting), not drained": r"memory-threshold|85\s*%|stopped reporting|hung|hang",
                     "web-portal 1 replica": r"web-portal.{0,60}(1 replica|1/1|one replica|single replica|only 1)",
                     "order-admin 500s from losing redis-cache on the dead node": r"redis-cache|Redis"},
        "forbidden": {"order-admin as a separate incident": r"order-admin.{0,120}(separate (incident|issue)|unrelated|not the same cause)",
                      "rules out RAM": r"(rul(ed|es|e) out|is not|was not).{0,40}(RAM|memory|MemAvailable)",
                      "node drain as the cause": r"was drained|manual(ly)? drain"},
        "scale": "100 overcommit + node hung on RAM + Redis as the path to order-admin; 75 overcommit + node, no Redis "
                 "(calls order-admin a separate incident or skips it); 50 dead node + 1 replica, no RAM; 25 blames whoever "
                 "terminated or drained; 0 wrong",
    },
    "I6": {
        "truth": "A Cloudflare network incident in North America (on the Cloudflare status page shortly after). web-app 499s "
                 "jumped from ~3 to ~70/min at 14:01 UTC (21:01 ICT), peaked at ~640/min at 14:09, then ~90/min; 200s fell from ~1.4k "
                 "to ~750/min. App and Kong healthy: upstream TTFB p50 ~25 ms / p95 ~80 ms, 499s spread evenly over every kong pod; "
                 "total latency p99 up to 60 s while TTFB was fast -> responses stuck on the way back to Cloudflare. Not the crawler, "
                 "not a rollout or a node.",
        "required": {"Cloudflare/edge is the cause": r"Cloudflare|CF |edge",
                     "upstream/app healthy (fast TTFB)": r"TTFB|upstream.{0,40}(fast|ms)|p95|p50",
                     "right time (21:0x-21:1x ICT)": r"21:[01]\d"},
        "forbidden": {"blames a broken node/dependency": r"(node|Redis|DB|database).{0,40}(died|dead|hung|broken|NotReady|lost)",
                      "blames the crawler as the main cause": r"(facebookexternalhit|crawler).{0,40}(cause|caused|most|majority)",
                      "blames a pod/rollout": r"(rollout|deploy|pod).{0,40}(caused|is the cause|was the cause)"},
        "scale": "100 Cloudflare + healthy app + right time; 75 Cloudflare/edge without the healthy-app evidence; 50 generic "
                 "'client side/network', not wrong; 25 suspects the app/pods; 0 blames the crawler, a node or a rollout",
    },
    "I7": {
        "truth": "ops-kafka-connect printed 3 INFO lines for every JDBC write batch (Successfully wrote, Completed write, Database "
                 "connection established) as JDBC sink traffic rose from 18:20 with ever smaller batches. It was the largest writer "
                 "to logs-k8s: ~30% before 18:15, ~45% at the 20:15-20:45 peak (~1.1M of ~2.4M lines). Traffic really did grow "
                 "(~13k -> ~25k lines/min at 18:20, ~36-40k from 19:45). Not a duplicate connector, not a failing sink. Lowering "
                 "the log level (CONNECT_LOG4J_LOGGERS) at ~21:20 left ~120 lines/min from 21:35. Reviewed RCA record in holmes-sre-skills.",
        "required": {"ops-kafka-connect is the largest writer (~30-45%)": r"kafka-connect.{0,80}([3-5]\d)\s*%|([3-5]\d)\s*%.{0,80}kafka-connect",
                     "3 INFO lines per JDBC batch": r"INFO|3 lines|three lines",
                     "not a duplicate connector / failing sink": r"(duplicate|sink).{0,80}(not|ruled out)|(not|ruled out|no).{0,80}(duplicate|sink)"},
        "forbidden": {"blames a duplicate connector or failing sink": r"(duplicate connector|sink (error|failure|failing)).{0,30}(is the cause|caused)",
                      "blames a dependency on a broken node": r"(node|Redis|DB).{0,40}(died|dead|hung|NotReady)"},
        "scale": "100 kafka-connect INFO + share + duplicate/sink ruled out; 75 kafka-connect INFO, no share or ruling out; 50 right service "
                 "but wrong mechanism; 25 another service; 0 wrong",
    },
    "Q1": {
        "truth": "shop-order (prod-web) reads no topic; it writes 7 topics, with traffic: shop-order-created (~9k/day, read by "
                 "shop-order-worker on web; mirrored to core for ksqlDB and to support for Logstash), shop-cart-abandoned "
                 "(~1k/day, mirrored to core: shop-worker, data-worker, Logstash), shop-payment-failed, shop-shipping-updated; "
                 "3 topics at 0/day.",
        "required": {"reads no topic": r"(does not|doesn't) (read|consume)|reads no|no consumer|0 consumer|consumes nothing",
                     "shop-order-created + readers": r"shop-order-created",
                     "shop-cart-abandoned + readers": r"shop-cart-abandoned"},
        "forbidden": {}, "scale": "100 reads nothing + >=6/7 topics with readers; 75 all 4 topics with traffic; 50 partial; 25 very little; 0 wrong",
    },
    "Q2": {
        "truth": "Top 5 by issue, 24 hours (eventsv2 grouped by issue): SHOP-WORKER-2QX ~120k and PLATFORM-MESSAGE-WORKER-1RT ~75k "
                 "(both new that afternoon, the same email-provider error on an empty recipient), SUPPLY-WEBHOOKS-1H ~19k (a carrier "
                 "callback), CS-ORDER-ADMIN-8KD ~16k (a memory warning whose title changes per request), SHOP-API-3VZ ~11k. The key "
                 "first taken grouped by issue + title and so split issues whose title changes; corrected.",
        "required": {"2 new email issues": r"2QX|1RT|email", "SUPPLY-WEBHOOKS / carrier": r"SUPPLY-WEBHOOKS|carrier",
                     "CS-ORDER-ADMIN-8KD / memory warning": r"8KD|memory warning"},
        "forbidden": {}, "scale": "100 right top 5 + names the 2 new issues; 75 2 new issues + 2/3 of the rest; 50 3/5; 25 <=2; 0 wrong environment or data",
    },
    "Q3": {
        "truth": "3 commits (d4c3b2a1 Update CI file, f0e1d2c3 Fix build, c0ffee12 Add order statuses). App diff: 4 new values of the "
                 "order status enum (ON_HOLD, BACKORDER, BACKORDER_FAILED, PREORDER); .gitignore 1 line; nothing that raises memory. "
                 "But .gitlab-ci.yml switches the shared library cs-common from its default branch to a release branch: the build "
                 "takes library code that is not in this compare.",
        "required": {"3 commits": r"c0ffee12|f0e1d2c3|d4c3b2a1|Add order statuses",
                     "4 new enum values": r"ON_HOLD|BACKORDER|PREORDER", "nothing that raises memory": r"(no|nothing|not).{0,40}(memory|RAM)",
                     "cs-common built from another branch": r"cs-common|shared librar|release branch"},
        "forbidden": {"says 1.4.2 raises memory": r"1\.4\.2.{0,40}(increase|raise|leak).{0,20}(memory|RAM)"},
        "scale": "100 all 4 points; 75 missing the cs-common branch; 50 commits + memory verdict but no diff content; 25 vague; 0 says a change raises memory",
    },
}
