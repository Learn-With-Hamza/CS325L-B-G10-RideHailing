// Member 1 demo: run with "make qemu CPUS=1"
#include "kernel/types.h"
#include "user/user.h"

int
main(void)
{
  int prio[3] = {2, 8, 5};
  int go[2];
  char c;

  setpriority(getpid(), 20); // parent finishes the setup first
  pipe(go);
  for (int i = 0; i < 3; i++) {
    int pid = fork();
    if (pid == 0) {
      read(go[0], &c, 1); // wait until every child is ready
      volatile int x = 0;
      for (int j = 0; j < 300000000; j++)
        x++;
      printf("child with priority %d finished\n", prio[i]);
      exit(0);
    }
    setpriority(pid, prio[i]);
    printf("created child %d with priority %d\n", pid, prio[i]);
  }
  write(go[1], "abc", 3);
  for (int i = 0; i < 3; i++)
    wait(0);
  exit(0);
}
