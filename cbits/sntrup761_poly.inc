/*
 * Derived from public domain source, written by (in alphabetical order):
 * - Daniel J. Bernstein
 * - Chitchanok Chuengsatiansup
 * - Tanja Lange
 * - Christine van Vredendaal
 *
 * The quadratic-time functions of sntrup761.c (supercop-20201130 crypto_kem/sntrup761/ref),
 * rewritten with GCC/Clang vector extensions: products are summed before reduction where
 * the sums fit, and every coefficient is reduced to the same representative as in the
 * reference code (-1..1 mod 3, -q12..q12 mod q), so the results are identical.
 * Constant time: no branches or memory indices depend on secret data.
 *
 * sntrup761.c includes this file once per instruction set, defining before each inclusion:
 *   POLY(name)  - the function name with an instruction-set suffix
 *   POLY_ATTR   - function attributes (e.g. target("avx2"))
 *   VLEN        - vector size in bytes (16 or 32)
 */

typedef int8_t POLY (v_i8) __attribute__ ((vector_size (VLEN)));
typedef int16_t POLY (v_i16) __attribute__ ((vector_size (VLEN)));
typedef int32_t POLY (v_i32) __attribute__ ((vector_size (VLEN)));
typedef uint32_t POLY (v_u32) __attribute__ ((vector_size (VLEN)));

/* x mod 3 in -1..1 for x in -2..2 */
static inline POLY_ATTR POLY (v_i8)
POLY (F3_freeze_small) (POLY (v_i8) x)
{
  x += (x < -1) & 3;
  x -= (x > 1) & 3;
  return x;
}

/* x/2^16 mod q in -q12..q12 for |x| < 2^15 q (signed Montgomery reduction) */
static inline POLY_ATTR POLY (v_i32)
POLY (Fq_montgomery) (POLY (v_i32) x)
{
  POLY (v_u32) mu = (POLY (v_u32)) x * (uint32_t) Fq_qinv;
  POLY (v_i32) m = ((POLY (v_i32)) (mu << 16)) >> 16;
  x = (x - m * q) >> 16;        /* -q < x < q */
  x += (x < -q12) & q;
  x -= (x > q12) & q;
  return x;
}

/* h = f*g in the ring R3 */
static POLY_ATTR void
POLY (R3_mult) (small * h, const small * f, const small * g)
{
  int16_t gp[p_pad] __attribute__ ((aligned (VLEN)));
  int16_t fg[2 * p_pad] __attribute__ ((aligned (VLEN)));
  POLY (v_i16) a, b;
  int i, j;

  memset (gp, 0, sizeof gp);
  memset (fg, 0, sizeof fg);
  for (i = 0; i < p; ++i)
    gp[i] = g[i];

  /* |fg[i]| <= p */
  for (i = 0; i < p; ++i)
    {
      int16_t fi = f[i];
      for (j = 0; j < p_pad; j += VLEN / 2)
        {
          memcpy (&a, &fg[i + j], VLEN);
          memcpy (&b, &gp[j], VLEN);
          a += fi * b;
          memcpy (&fg[i + j], &a, VLEN);
        }
    }

  /* x^p = x+1; fg[2p-1] = 0 */
  h[0] = F3_freeze (fg[0] + fg[p]);
  for (i = 1; i < p; ++i)
    h[i] = F3_freeze (fg[i] + fg[i + p] + fg[i + p - 1]);
}

/* h = f*g in the ring Rq */
static POLY_ATTR void
POLY (Rq_mult_small) (Fq * h, const Fq * f, const small * g)
{
  int32_t fp[p_pad] __attribute__ ((aligned (VLEN)));
  int32_t fg[2 * p_pad] __attribute__ ((aligned (VLEN)));
  POLY (v_i32) a, b;
  int i, j;

  memset (fp, 0, sizeof fp);
  memset (fg, 0, sizeof fg);
  for (i = 0; i < p; ++i)
    fp[i] = f[i];

  /* |fg[i]| <= p q12 */
  for (i = 0; i < p; ++i)
    {
      int32_t gi = g[i];
      for (j = 0; j < p_pad; j += VLEN / 4)
        {
          memcpy (&a, &fg[i + j], VLEN);
          memcpy (&b, &fp[j], VLEN);
          a += gi * b;
          memcpy (&fg[i + j], &a, VLEN);
        }
    }

  h[0] = Fq_freeze (fg[0] + fg[p]);
  for (i = 1; i < p; ++i)
    h[i] = Fq_freeze (fg[i] + fg[i + p] + fg[i + p - 1]);
}

/* returns 0 if recip succeeded; else -1 */
static POLY_ATTR int
POLY (R3_recip) (small * out, const small * in)
{
  /* coefficients p+1..p_pad-1 stay 0 */
  small f[p_pad] __attribute__ ((aligned (VLEN)));
  small g[p_pad] __attribute__ ((aligned (VLEN)));
  small v[p_pad] __attribute__ ((aligned (VLEN)));
  small r[p_pad] __attribute__ ((aligned (VLEN)));
  POLY (v_i8) vf, vg, vv, vr, t;
  int i, loop, delta;
  int sign, swap;

  memset (f, 0, sizeof f);
  memset (g, 0, sizeof g);
  memset (v, 0, sizeof v);
  memset (r, 0, sizeof r);
  r[0] = 1;
  f[0] = 1;
  f[p - 1] = f[p] = -1;
  for (i = 0; i < p; ++i)
    g[p - 1 - i] = in[i];

  delta = 1;

  for (loop = 0; loop < 2 * p - 1; ++loop)
    {
      memmove (v + 1, v, p);
      v[0] = 0;

      sign = -g[0] * f[0];
      swap = int16_t_negative_mask (-delta) & int16_t_nonzero_mask (g[0]);
      delta ^= swap & (delta ^ -delta);
      delta += 1;

      for (i = 0; i < p_pad; i += VLEN)
        {
          memcpy (&vf, &f[i], VLEN);
          memcpy (&vg, &g[i], VLEN);
          memcpy (&vv, &v[i], VLEN);
          memcpy (&vr, &r[i], VLEN);
          t = (int8_t) swap & (vf ^ vg);
          vf ^= t;
          vg ^= t;
          t = (int8_t) swap & (vv ^ vr);
          vv ^= t;
          vr ^= t;
          vg = POLY (F3_freeze_small) (vg + (int8_t) sign * vf);
          vr = POLY (F3_freeze_small) (vr + (int8_t) sign * vv);
          memcpy (&f[i], &vf, VLEN);
          memcpy (&g[i], &vg, VLEN);
          memcpy (&v[i], &vv, VLEN);
          memcpy (&r[i], &vr, VLEN);
        }

      memmove (g, g + 1, p);
      g[p] = 0;
    }

  sign = f[0];
  for (i = 0; i < p; ++i)
    out[i] = sign * v[p - 1 - i];

  return int16_t_nonzero_mask (delta);
}

/* out = 1/(3*in) in Rq */
/* returns 0 if recip succeeded; else -1 */
static POLY_ATTR int
POLY (Rq_recip3) (Fq * out, const small * in)
{
  /* coefficients p+1..p_pad-1 stay 0 */
  int32_t f[p_pad] __attribute__ ((aligned (VLEN)));
  int32_t g[p_pad] __attribute__ ((aligned (VLEN)));
  int32_t v[p_pad] __attribute__ ((aligned (VLEN)));
  int32_t r[p_pad] __attribute__ ((aligned (VLEN)));
  POLY (v_i32) vf, vg, vv, vr, t;
  int i, loop, delta;
  int swap;
  int32_t f0, g0;
  Fq scale;

  memset (f, 0, sizeof f);
  memset (g, 0, sizeof g);
  memset (v, 0, sizeof v);
  memset (r, 0, sizeof r);
  r[0] = Fq_recip (3);
  f[0] = 1;
  f[p - 1] = f[p] = -1;
  for (i = 0; i < p; ++i)
    g[p - 1 - i] = in[i];

  delta = 1;

  for (loop = 0; loop < 2 * p - 1; ++loop)
    {
      memmove (v + 1, v, p * sizeof (int32_t));
      v[0] = 0;

      swap = int16_t_negative_mask (-delta) & int16_t_nonzero_mask (g[0]);
      delta ^= swap & (delta ^ -delta);
      delta += 1;

      /* f[0], g[0] after the swap, times 2^16 for Fq_montgomery */
      f0 = Fq_freeze (Fq_mont_r * ((swap & g[0]) | (~swap & f[0])));
      g0 = Fq_freeze (Fq_mont_r * ((swap & f[0]) | (~swap & g[0])));

      for (i = 0; i < p_pad; i += VLEN / 4)
        {
          memcpy (&vf, &f[i], VLEN);
          memcpy (&vg, &g[i], VLEN);
          memcpy (&vv, &v[i], VLEN);
          memcpy (&vr, &r[i], VLEN);
          t = swap & (vf ^ vg);
          vf ^= t;
          vg ^= t;
          t = swap & (vv ^ vr);
          vv ^= t;
          vr ^= t;
          vg = POLY (Fq_montgomery) (f0 * vg - g0 * vf);
          vr = POLY (Fq_montgomery) (f0 * vr - g0 * vv);
          memcpy (&f[i], &vf, VLEN);
          memcpy (&g[i], &vg, VLEN);
          memcpy (&v[i], &vv, VLEN);
          memcpy (&r[i], &vr, VLEN);
        }

      memmove (g, g + 1, p * sizeof (int32_t));
      g[p] = 0;
    }

  scale = Fq_recip (f[0]);
  for (i = 0; i < p; ++i)
    out[i] = Fq_freeze (scale * v[p - 1 - i]);

  return int16_t_nonzero_mask (delta);
}
