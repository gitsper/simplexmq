/* S4: compare the new sntrup761 (dispatched, generic and AVX2 primitives) with simplexmq's
   reference code at 475c496e: primitives on random and edge-case inputs, the KEM with a
   deterministic RNG. Usage: kat <kem-seeds> <primitive-iterations> */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "ref/sntrup761.h"
#define P 761
typedef int8_t small; typedef int16_t Fq;
int old_keypair (uint8_t *, uint8_t *, void *, sntrup761_random_func *);
void old_enc (uint8_t *, uint8_t *, const uint8_t *, void *, sntrup761_random_func *);
void old_dec (uint8_t *, const uint8_t *, const uint8_t *);
#define DECL(pre) \
  int pre##_R3_recip (small *, const small *); int pre##_Rq_recip3 (Fq *, const small *); \
  void pre##_R3_mult (small *, const small *, const small *); void pre##_Rq_mult_small (Fq *, const Fq *, const small *);
DECL(old) DECL(new) DECL(gen) DECL(vec)

static uint64_t s;
static uint64_t next (void) { uint64_t z = (s += 0x9e3779b97f4a7c15ULL); z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL; z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL; return z ^ (z >> 31); }
static void rng (void *ctx, size_t n, uint8_t *d) { uint64_t *st = ctx; for (size_t i = 0; i < n; i++) { uint64_t z = (*st += 0x9e3779b97f4a7c15ULL); z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL; z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL; d[i] = (uint8_t) (z ^ (z >> 31)); } }

static long fails, checks, r3fail, rqfail;
static void check (int ok, const char *what, long it) { checks++; if (!ok) { fails++; if (fails < 20) printf("MISMATCH %s at %ld\n", what, it); } }

/* inputs: mode selects a distribution */
static void small_in (small *x, int mode, int allow2) {
  for (int i = 0; i < P; i++) {
    uint64_t r = next ();
    switch (mode) {
    case 0: x[i] = (small) (r % 3) - 1; break;                    /* uniform -1..1 */
    case 1: x[i] = (r % 8 == 0) ? (small) (r % 3) - 1 : 0; break; /* sparse */
    case 2: x[i] = 1; break; case 3: x[i] = -1; break; case 4: x[i] = 0; break;
    case 5: x[i] = (r & 1) ? 1 : -1; break;
    default: x[i] = (small) (r % 4) - 1; break;                   /* -1..2 (malformed secret keys) */
    }
    if (!allow2 && x[i] == 2) x[i] = 0;
  }
  if (mode == 6 && !allow2) x[next () % P] = 1;
}
static void fq_in (Fq *x, int mode) {
  for (int i = 0; i < P; i++) {
    uint64_t r = next ();
    switch (mode % 4) {
    case 0: x[i] = (Fq) (r % 4591) - 2295; break;
    case 1: x[i] = 2295; break; case 2: x[i] = -2295; break;
    default: x[i] = (r & 1) ? 2295 : -2295; break;
    }
  }
}

int main (int argc, char **argv) {
  long nkem = argc > 1 ? atol (argv[1]) : 1000, nprim = argc > 2 ? atol (argv[2]) : 1000;
  s = 42;
  /* primitives */
  for (long it = 0; it < nprim; it++) {
    small a[P], b[P], o1[P], o2[P], o3[P], o4[P]; Fq f[P], h1[P], h2[P], h3[P], h4[P];
    int mode = it % 8;
    small_in (a, mode < 7 ? mode : 0, 0);
    if (it % 97 == 5) { memset (a, 0, P); a[it % P] = 1; }          /* monomials: invertible */
    if (it % 89 == 7) { for (int i = 0; i < P; i++) a[i] = (i % 2) ? 1 : -1; }
    int r1 = old_R3_recip (o1, a), r2 = new_R3_recip (o2, a), r3 = gen_R3_recip (o3, a), r4 = vec_R3_recip (o4, a);
    check (r1 == r2 && r1 == r3 && r1 == r4, "R3_recip ret", it); r3fail += r1 != 0;
    check (!memcmp (o1, o2, P) && !memcmp (o1, o3, P) && !memcmp (o1, o4, P), "R3_recip out", it);
    r1 = old_Rq_recip3 (h1, a); r2 = new_Rq_recip3 (h2, a); r3 = gen_Rq_recip3 (h3, a); r4 = vec_Rq_recip3 (h4, a);
    check (r1 == r2 && r1 == r3 && r1 == r4, "Rq_recip3 ret", it); rqfail += r1 != 0;
    check (!memcmp (h1, h2, sizeof h1) && !memcmp (h1, h3, sizeof h1) && !memcmp (h1, h4, sizeof h1), "Rq_recip3 out", it);
    small_in (a, it % 8, 1); small_in (b, (it / 8) % 8, 1);
    old_R3_mult (o1, a, b); new_R3_mult (o2, a, b); gen_R3_mult (o3, a, b); vec_R3_mult (o4, a, b);
    check (!memcmp (o1, o2, P) && !memcmp (o1, o3, P) && !memcmp (o1, o4, P), "R3_mult", it);
    fq_in (f, it); small_in (a, (it / 4) % 8, 1);
    old_Rq_mult_small (h1, f, a); new_Rq_mult_small (h2, f, a); gen_Rq_mult_small (h3, f, a); vec_Rq_mult_small (h4, f, a);
    check (!memcmp (h1, h2, sizeof h1) && !memcmp (h1, h3, sizeof h1) && !memcmp (h1, h4, sizeof h1), "Rq_mult_small", it);
  }
  /* KEM: same RNG stream into both */
  long keyfail = 0;
  for (long it = 0; it < nkem; it++) {
    static uint8_t pk1[SNTRUP761_PUBLICKEY_SIZE], sk1[SNTRUP761_SECRETKEY_SIZE], pk2[SNTRUP761_PUBLICKEY_SIZE], sk2[SNTRUP761_SECRETKEY_SIZE];
    static uint8_t c1[SNTRUP761_CIPHERTEXT_SIZE], c2[SNTRUP761_CIPHERTEXT_SIZE], k1[32], k2[32], d1[32], d2[32];
    uint64_t st1 = it * 1000003ULL + 7, st2 = st1;
    int r1 = old_keypair (pk1, sk1, &st1, rng), r2 = sntrup761_keypair (pk2, sk2, &st2, rng);
    keyfail += r1 != 0;
    check (r1 == r2 && st1 == st2 && !memcmp (pk1, pk2, sizeof pk1) && !memcmp (sk1, sk2, sizeof sk1), "keypair", it);
    old_enc (c1, k1, pk1, &st1, rng); sntrup761_enc (c2, k2, pk2, &st2, rng);
    check (st1 == st2 && !memcmp (c1, c2, sizeof c1) && !memcmp (k1, k2, 32), "enc", it);
    old_dec (d1, c1, sk1); sntrup761_dec (d2, c1, sk1);
    check (!memcmp (d1, d2, 32) && !memcmp (d1, k1, 32), "dec", it);
    /* implicit rejection: flip a bit / random ciphertext; malformed secret key */
    c1[next () % sizeof c1] ^= (uint8_t) (1 << (next () % 8));
    old_dec (d1, c1, sk1); sntrup761_dec (d2, c1, sk1);
    check (!memcmp (d1, d2, 32) && memcmp (d1, k1, 32), "dec tampered", it);
    rng (&st1, sizeof c1, c1);
    old_dec (d1, c1, sk1); sntrup761_dec (d2, c1, sk1);
    check (!memcmp (d1, d2, 32), "dec random c", it);
    if (it % 10 == 0) {
      rng (&st1, sizeof sk1, sk1);
      old_dec (d1, c2, sk1); sntrup761_dec (d2, c2, sk1);
      check (!memcmp (d1, d2, 32), "dec random sk", it);
    }
  }
  printf ("checks %ld, mismatches %ld, keygen failures %ld, non-invertible R3 %ld Rq %ld (prim %ld, kem %ld)\n", checks, fails, keyfail, r3fail, rqfail, nprim, nkem);
  return fails != 0;
}
