# Mujtaba Bashir: Driver Fleet

Part of the OS Lab project *Ride Hailing Dispatch Simulator* (Air University Islamabad, Group 10).

## What this module does

- 4 drivers, one thread each with a 256 KB stack
- fork + exec ./driver_sim per trip, own process group (setpgid)
- SIGUSR1 marks a driver offline and the ride is reassigned
- Semaphore for free drivers, mutex for the driver table
- Handles a broken pipe on /tmp/trip_done (keeps and retries messages)
- Sends finished trips to Payments

## My files in this upload

- `src/fleet.cpp`
- `src/driver_sim.cpp`
- `xv6/user/counttest.c`

## My xv6 system call

`getsyscount(int pid)`. Kernel files I changed:

- kernel/proc.h (field: syscount)
- kernel/proc.c (allocproc resets it, kprocinfo)
- kernel/syscall.c (syscall() adds 1 per call)
- kernel/sysproc.c (sys_getsyscount)
- kernel/syscall.h, kernel/defs.h
- user/user.h, user/usys.pl
- user/counttest.c (demo, in this zip)

## How to build and run the whole project

The shared files (Makefile, common.h, algos.h, dashboard.cpp) and the xv6 kernel are in the group repository.

```bash
sudo apt install -y build-essential qtbase5-dev python3
cd ride
make -j2
sh run.sh
```
