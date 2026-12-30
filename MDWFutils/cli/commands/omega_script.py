"""Omega baryon script command built on BaseCommand."""

from ..command import BaseCommand
from ...exceptions import ValidationError
from ...jobs.omega import OmegaContextBuilder, OmegaInputContextBuilder


class OmegaCommand(BaseCommand):
    name = "omega-script"
    aliases = ["omega"]
    help = "Generate WIT Omega baryon SLURM script"
    job_builder_class = OmegaContextBuilder
    input_builder_class = OmegaInputContextBuilder
    default_variant = "default"

    def _build_description(self) -> str:
        base = super()._build_description()
        examples = """

OUTPUTS:
  omega/DWF_omega.in
  omega/slurm/omega_<first>_<last>.sh  (reads ../cnfg_coul/couln<cfg>)

NOTES:
  Pass multi-value WIT parameters comma-separated (pos, mom, twist, QuarkSmear);
  they are rendered space-separated in DWF_omega.in.
  AMA.NT defaults to ensemble T when omitted.
  batch_mode=per_config (default) generates a script that loops over each
  configuration, skips configs whose DATA/Omega_couln<CFG>.bin output already
  exists, and rewrites the input per config with first=last=CFG and a
  deterministic Propagator seed derived from the ensemble ID and config number.
  batch_mode=single renders one input file covering the full range (legacy).

EXAMPLES:
  mdwf_db omega-script -e 5 -i "Configurations.first=148 Configurations.last=148"
  mdwf_db omega -e . -i "Configurations.first=148 Configurations.last=200 Propagator_0.QuarkSmear=25,1,0"
  mdwf_db omega -e . -i "Configurations.first=148 Configurations.last=200" -j "batch_mode=single"
  mdwf_db omega-script -e 5 -i "AMA.SLOPPY_PREC=1E-6" -j "omp_num_threads=16" --update
  mdwf_db omega-script -e 5 --dry-run
  mdwf_db omega-script --params"""
        return base + examples

    def custom_validation(self, input_params, job_params, ensemble):
        first = input_params.get("Configurations.first")
        last = input_params.get("Configurations.last")
        if first is not None and last is not None and last < first:
            raise ValidationError("Configurations.last must be >= Configurations.first")
        step = input_params.get("Configurations.step")
        if step is not None and step < 1:
            raise ValidationError("Configurations.step must be >= 1")
        omp = job_params.get("omp_num_threads")
        if omp is not None and omp < 1:
            raise ValidationError("omp_num_threads must be >= 1")


def register(subparsers):
    OmegaCommand().register(subparsers)
