# Nimra Zulfiqar: Rider Service

Part of the OS Lab project *Ride Hailing Dispatch Simulator* (Air University Islamabad, Group 10).

## What this module does

- Creates ride requests with ./rider_gen (fork + exec, pipe, waitpid)
- Queues requests; FCFS or Shortest Job First
- SIGALRM tick every second creates and expires requests
- Intake thread and dispatcher thread (detached), semaphore + mutex
- Pause, resume and cancel a ride with killpg (extra feature)
- Sends rides to the fleet on FIFO /tmp/ride_req, receives surge on /tmp/surge

## My files in this upload

- `src/rider_service.cpp`
- `src/rider_gen.cpp`
- `xv6/user/priotest.c`

## My xv6 system call

`setpriority(int pid, int prio)`. Kernel files I changed:

- kernel/proc.h (field: priority)
- kernel/proc.c (allocproc default 10, scheduler(), ksetpriority)
- kernel/sysproc.c (sys_setpriority)
- kernel/syscall.h, kernel/syscall.c, kernel/defs.h
- user/user.h, user/usys.pl
- user/priotest.c (demo, in this zip)

## How to build and run the whole project

The shared files (Makefile, common.h, algos.h, dashboard.cpp) and the xv6 kernel are in the group repository.

```bash
sudo apt install -y build-essential qtbase5-dev python3
cd ride
make -j2
sh run.sh
```
