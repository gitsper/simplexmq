/* S4: sntrup761 keypair/enc/dec time, reference (simplexmq 475c496e) vs new, in one binary.
   Usage: bench-s4 [rounds] [ops-per-round]; prints the median per op in microseconds */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "ref/sntrup761.h"
int old_keypair (uint8_t *, uint8_t *, void *, sntrup761_random_func *);
void old_enc (uint8_t *, uint8_t *, const uint8_t *, void *, sntrup761_random_func *);
void old_dec (uint8_t *, const uint8_t *, const uint8_t *);
static void rnd (void *ctx, size_t n, uint8_t *d) { uint64_t *s = ctx; for (size_t i = 0; i < n; i++) { *s = *s * 6364136223846793005ULL + 1442695040888963407ULL; d[i] = (uint8_t) (*s >> 56); } }
static double now (void) { struct timespec t; clock_gettime (CLOCK_MONOTONIC, &t); return t.tv_sec * 1e6 + t.tv_nsec / 1e3; }
static int cmp (const void *a, const void *b) { double x = *(const double *) a, y = *(const double *) b; return (x > y) - (x < y); }
static double med (double *v, int n) { qsort (v, n, sizeof *v, cmp); return v[n / 2]; }
typedef int (*kp_f) (uint8_t *, uint8_t *, void *, sntrup761_random_func *);
typedef void (*enc_f) (uint8_t *, uint8_t *, const uint8_t *, void *, sntrup761_random_func *);
typedef void (*dec_f) (uint8_t *, const uint8_t *, const uint8_t *);
static void run (const char *name, kp_f kp, enc_f enc, dec_f dec, int rounds, int n) {
  static uint8_t pk[SNTRUP761_PUBLICKEY_SIZE], sk[SNTRUP761_SECRETKEY_SIZE], c[SNTRUP761_CIPHERTEXT_SIZE], k[32], k2[32];
  double tk[101], te[101], td[101]; uint64_t s = 1; int ok = 1;
  for (int r = 0; r < rounds; r++) {
    double t = now (); for (int i = 0; i < n; i++) kp (pk, sk, &s, rnd); tk[r] = (now () - t) / n;
    t = now (); for (int i = 0; i < n; i++) enc (c, k, pk, &s, rnd); te[r] = (now () - t) / n;
    t = now (); for (int i = 0; i < n; i++) dec (k2, c, sk); td[r] = (now () - t) / n;
    ok &= !memcmp (k, k2, 32);
  }
  printf ("%-8s keypair %9.1f  enc %8.1f  dec %8.1f  us  (median of %d rounds x %d ops, ok=%d)\n", name, med (tk, rounds), med (te, rounds), med (td, rounds), rounds, n, ok);
}
int main (int argc, char **argv) {
  int rounds = argc > 1 ? atoi (argv[1]) : 11, n = argc > 2 ? atoi (argv[2]) : 20;
  if (rounds > 101) rounds = 101;
  run ("new", sntrup761_keypair, sntrup761_enc, sntrup761_dec, rounds, n * 10);
  run ("ref", old_keypair, old_enc, old_dec, rounds, n);
  return 0;
}
