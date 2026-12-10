# Team Hardware & Environment Specifications (P0-3)

This document records the hardware and software specifications of all nodes participating in the **Distributed Hash-Cracking System** cluster. These specs serve as the baseline reference for single-machine benchmarks (`P1-2`) and multi-node speedup calculations (`P4-3`, `P5-1`).

## Cluster Nodes

| Member | Node Role | CPU | Physical Cores | Logical Processors | RAM | OS | Installed JDK |
| :--- | :--- | :--- | :---: | :---: | :--- | :--- | :--- |
| **Ahmed** | Coordinator / Worker | Intel Core i7-8850H | 6 | 12 | 32 GB | Windows 11 Pro (64-bit) | Java 21 LTS |
| **Adham** | Worker | AMD Ryzen 7 7435HS (3.10 GHz) | 8 | 16 | 16 GB (15.82 GB usable) | Windows 11 Home Single Language (Build 26300, 64-bit) | OpenJDK 25.0.5 LTS |
| **Dewidar** | Worker / Testing | AMD Ryzen 5 5600H | 6 | 12 | 16 GB DDR4 | Windows 11 Pro (Build 26300) | Amazon Corretto 23.0.2 |

## Cluster Aggregate Capacity
- **Total Nodes:** 3 Windows 11 machines
- **Total Compute:** 20 Physical Cores / 40 Logical Processors
- **Total Memory:** 64 GB RAM

## Shared Environment Standards
- **Target Bytecode Compatibility:** Java 17 (all builds compiled with `javac --release 17`).
- **Transport Protocol:** TCP Sockets on **Port `5000`** (inbound and outbound rules enabled on active firewall profiles, scoped to local-subnet peers).
- **Network Setup:** Local Area Network (LAN / Wi-Fi) with direct IP connectivity between Coordinator and Workers.