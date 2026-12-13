#include "../../cbits/sntrup761.c"
#ifndef SNTRUP761_AVX2
#define A(n) n##_generic
#else
#define A(n) n##_avx2
#endif
int new_R3_recip (small *o, const small *i) { return R3_recip (o, i); }
int new_Rq_recip3 (Fq *o, const small *i) { return Rq_recip3 (o, i); }
void new_R3_mult (small *h, const small *f, const small *g) { R3_mult (h, f, g); }
void new_Rq_mult_small (Fq *h, const Fq *f, const small *g) { Rq_mult_small (h, f, g); }
int gen_R3_recip (small *o, const small *i) { return R3_recip_generic (o, i); }
int gen_Rq_recip3 (Fq *o, const small *i) { return Rq_recip3_generic (o, i); }
void gen_R3_mult (small *h, const small *f, const small *g) { R3_mult_generic (h, f, g); }
void gen_Rq_mult_small (Fq *h, const Fq *f, const small *g) { Rq_mult_small_generic (h, f, g); }
int vec_R3_recip (small *o, const small *i) { return A(R3_recip) (o, i); }
int vec_Rq_recip3 (Fq *o, const small *i) { return A(Rq_recip3) (o, i); }
void vec_R3_mult (small *h, const small *f, const small *g) { A(R3_mult) (h, f, g); }
void vec_Rq_mult_small (Fq *h, const Fq *f, const small *g) { A(Rq_mult_small) (h, f, g); }
