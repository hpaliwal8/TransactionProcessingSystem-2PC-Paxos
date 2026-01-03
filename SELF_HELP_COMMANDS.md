### 1. PostgreSQL Process Check Command
ps aux | grep postgres | grep -v grep
### Or more specifically for your paxos databases:
ps aux | grep "postgres.*paxos_c" | grep -v grep


For nodes servers:
pkill - *node_server.py && sleep 1 && echo "Nodes stopped"
ps aux | grep *node_server.py



Level	         Replication	             Wait for ACK	Ordering
Linearizable	 Yes (Paxos)	             Yes	        Total order
Causal	         Yes (async Paxos)	         No	            Per-client order
Eventual	     Yes (async, fire-forget)	 No	            None


Flow ->
1. Linerizable:
get request -> leader election -> paxos replication -> execute

2. Causal:
get request -> leader election -> execute and respond -> per-client local Paxos replication

3. Eventual
get request -> leader election -> execute and respond -> unordered replication
