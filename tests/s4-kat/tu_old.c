#define sntrup761_keypair old_keypair
#define sntrup761_enc old_enc
#define sntrup761_dec old_dec
#include "ref/sntrup761.c"
int old_R3_recip (small *o, const small *i) { return R3_recip (o, i); }
int old_Rq_recip3 (Fq *o, const small *i) { return Rq_recip3 (o, i); }
void old_R3_mult (small *h, const small *f, const small *g) { R3_mult (h, f, g); }
void old_Rq_mult_small (Fq *h, const Fq *f, const small *g) { Rq_mult_small (h, f, g); }
