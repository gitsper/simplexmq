# Streamlined NTRU Prime: sntrup761

The implementation of sntrup761 is the _exact_ copy from this [Internet draft](https://www.ietf.org/archive/id/draft-josefsson-ntruprime-streamlined-00.html),
except for the quadratic-time polynomial functions (`R3_mult`, `R3_recip`, `Rq_mult_small`, `Rq_recip3`), which are in `sntrup761_poly.inc`.
They compute the same results as the draft's code: products are summed before reduction where the sums fit, and they are written with
GCC/Clang vector extensions, so compilers use SIMD instructions (SSE2, NEON). On x86_64 the file is compiled a second time for AVX2,
chosen at run time with `cpuid`. Keys, ciphertexts and shared secrets are bit-identical to the draft's code for the same random bytes.
