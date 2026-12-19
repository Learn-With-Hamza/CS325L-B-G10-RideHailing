// Member 2 demo
#include "kernel/types.h"
#include "user/user.h"

int
main(void)
{
  int pid = getpid();
  int before = getsyscount(pid);
  for (int i = 0; i < 5; i++)
    getpid();
  int after = getsyscount(pid);
  // 5 getpid calls + the second getsyscount call = 6
  int diff = after - before;
  printf("system calls before: %d, after: %d, difference: %d\n", before, after, diff);
  exit(0);
}
