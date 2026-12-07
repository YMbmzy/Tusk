# Running Benchmarks
This document explains how to benchmark the codebase and read benchmarks' results. Cloud benchmarks run on Alibaba Cloud ECS, on the testbed shared with the Jcarus, sMVBA and GradedDAG benchmarks (see [Alibaba Cloud Benchmarks](#alibaba-cloud-benchmarks)).

## Local Benchmarks
When running benchmarks, the codebase is automatically compiled with the feature flag `benchmark`. This enables the node to print some special log entries that are then read by the python scripts and used to compute performance. These special log entries are clearly indicated with comments in the code: make sure to not alter them (otherwise the benchmark scripts will fail to interpret the logs).

### Parametrize the benchmark
After cloning the repo and [installing all dependencies](https://github.com/asonnino/narwhal#quick-start), you can use [Fabric](http://www.fabfile.org/) to run benchmarks on your local machine.  Locate the task called `local` in the file [fabfile.py](https://github.com/asonnino/narwhal/blob/master/benchmark/fabfile.py):
```python
@task
def local(ctx):
    ...
```
The task specifies two types of parameters, the *benchmark parameters* and the *nodes parameters*. The benchmark parameters look as follows:
```python
bench_params = {
    'nodes': 4,
    'workers': 1,
    'rate': 10_000,
    'tx_size': 256,
    'faults': 0,
    'duration': 30,
    'node_sync_delay': 500,
}
```
They specify the number of primaries (`nodes`) and workers per primary (`workers`) to deploy, the input rate (tx/s) at which the clients submits transactions to the system (`rate`), the size of each transaction in bytes (`tx_size`), the number of faulty nodes ('faults), the duration of the benchmark in seconds (`duration`), and how long after booting the nodes the clients start sending transactions in ms (`node_sync_delay`, Jcarus' node parameter of the same name; Tusk clients start sending as soon as the nodes are reachable, so the scripts boot them that much later). The minimum transaction size is 9 bytes, this ensure that the transactions of a client are all different. The benchmarking script will deploy as many clients as workers and divide the input rate equally amongst each client. For instance, if you configure the testbed with 4 nodes, 1 worker per node, and an input rate of 1,000 tx/s (as in the example above), the scripts will deploy 4 clients each submitting transactions to one node at a rate of 250 tx/s. When the parameters `faults` is set to `f > 0`, the last `f` nodes and clients are not booted; the system will thus run with `n-f` nodes (and `n-f` clients). 

The nodes parameters determine the configuration for the primaries and workers:
```python
node_params = {
    'header_size': 1_000,
    'max_header_delay': 200,
    'gc_depth': 50,
    'sync_retry_delay': 100_000,
    'sync_retry_nodes': 3,
    'batch_size': 256_000,
    'max_batch_delay': 200
}
```
They are defined as follows:
* `header_size`: The size of the transactions referenced by a header. The primary creates a new header when it has enough parents and enough batches to reach `header_size`. It is also the maximum: a header only takes the oldest batches whose transactions fit in `header_size` (at least one batch), and the remaining batches wait for the next headers. Denominated in bytes.
* `max_header_delay`: The maximum delay that the primary waits between generating two headers, even if the header did not reach `max_header_size`. Denominated in ms.
* `gc_depth`: The depth of the garbage collection (Denominated in number of rounds).
* `sync_retry_delay`: The delay after which the synchronizer retries to send sync requests. Denominated in ms.
* `sync_retry_nodes`: Determine with how many nodes to sync when re-trying to send sync-request. These nodes are picked at random from the committee.
* `batch_size`: The preferred batch size. The workers seal a batch of transactions when it reaches this size. Denominated in bytes.
* `max_batch_delay`: The delay after which the workers seal a batch of transactions, even if `max_batch_size` is not reached. Denominated in ms.

### Run the benchmark
Once you specified both `bench_params` and `node_params` as desired, run:
```
$ fab local
```
This command first recompiles your code in `release` mode (and with the `benchmark` feature flag activated), thus ensuring you always benchmark the latest version of your code. This may take a long time the first time you run it. It then generates the configuration files and keys for each node, and runs the benchmarks with the specified parameters. It finally parses the logs and displays a summary of the execution similarly to the one below. All the configuration and key files are hidden JSON files; i.e., their name starts with a dot (`.`), such as `.committee.json`.
```
-----------------------------------------
 SUMMARY:
-----------------------------------------
 + CONFIG:
 Committee size: 4 nodes
 Input rate: 10,000 tx/s
 Transaction size: 256 B
 Faults: 0 nodes
 Execution time: 30 s
 Worker(s) per node: 1 worker(s)
 Collocate primary and workers: True

 Header size: 1,000 B
 Max header delay: 200 ms
 GC depth: 50 round(s)
 Sync retry delay: 100,000 ms
 Sync retry nodes: 3 node(s)
 batch size: 256,000 B
 Max batch delay: 200 ms

 + RESULTS:
 Consensus TPS: 8,907 tx/s
 Consensus BPS: 2,280,149 B/s
 Consensus latency: 1,173 ms

 End-to-end TPS: 8,845 tx/s
 End-to-end BPS: 2,264,323 B/s
 End-to-end latency: 1,392 ms
 End-to-end committed samples: 2,101/2,408
-----------------------------------------
```
The 'Consensus TPS' and 'Consensus latency' respectively report the average throughput and latency without considering the client. The consensus latency thus refers to the time elapsed between the block's creation and its commit. In contrast, 'End-to-end TPS' and 'End-to-end latency' report the performance of the whole system, starting from when the client submits the transaction. The end-to-end latency is often called 'client-perceived latency'. To accurately measure this value without degrading performance, the client periodically submits 'sample' transactions that are tracked across all the modules until they get committed into a block; the benchmark scripts use sample transactions to estimate the end-to-end latency. 'End-to-end committed samples' is a diagnostic: samples not committed before the run ends are excluded from the latency. The metrics are computed exactly as in the Jcarus benchmark. Logs and results are kept per run in `logs/<timestamp>/` and `results/<timestamp>/`.

## Alibaba Cloud Benchmarks
Cloud benchmarks reuse the Alibaba Cloud scripts of the [Jcarus benchmark](https://github.com/YMbmzy/Jcarus#readme). `benchmark/alibaba/` is identical in the sMVBA, Tusk and GradedDAG repositories except `remote.py`, which runs Tusk's primaries, workers and clients; it differs from Jcarus only where sharing its testbed requires it (named ports, a per-protocol working directory, the collector directory taken from `repo.name` plus the Go toolchain, and `fab install` opening the shared port range). Follow the Jcarus README for credentials, `settings.json`, the collector and the testbed life cycle (`fab create`, `fab install`, `fab remote`, `fab collector-download`, `fab destroy`); the same commands work from this directory.

The Jcarus, sMVBA, Tusk and GradedDAG benchmarks share one testbed and one collector: keep `instances.name`, `instances.type`, `instances.regions` and the key settings identical in all four `settings.json` files, and create the machines once. Tusk keeps its files in `~/Tusk` on the nodes and the collector (`repo.name`), so protocols can take turns on the same machines; run one protocol at a time.

Remote runs deploy one primary and one collocated worker per machine (`workers: 1`, `collocate: True`), and every machine listens on the named ports of `settings.json` (5000-5004, inside the shared 5000-9999 range). A testbed created by Jcarus only opens Jcarus' ports: run `fab install` from this directory once to add the 5000-9999 rule to its security groups. The run lasts `duration` seconds from the nodes' boot; clients start `node_sync_delay` ms after the boot, like the Jcarus clients.
