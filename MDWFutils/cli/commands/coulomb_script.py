"""Coulomb gauge-fixing script command implemented via BaseCommand."""

from ..command import BaseCommand
from ...exceptions import ValidationError
from ...jobs.coulomb import CoulombContextBuilder
from ...jobs.glu import GluContextBuilder


class CoulombCommand(BaseCommand):
    name = "coulomb-script"
    aliases = ["coulomb"]
    help = "Generate GLU Coulomb gauge-fixing SLURM script"
    job_builder_class = CoulombContextBuilder
    input_builder_class = GluContextBuilder
    default_variant = "default"

    def _build_description(self) -> str:
        base = super()._build_description()
        examples = """
        
        OUTPUTS:
          cnfg_coul/glu_coul.in
          cnfg_coul/slurm/coulomb_<start>_<end>.sh  (writes cnfg_coul/couln<cfg>)
                
        EXAMPLES:
          mdwf_db coulomb-script -e 5 -j "config_start=148 config_end=200"
          mdwf_db coulomb -e . -j "config_start=148 config_end=148 nsim=4"
          mdwf_db coulomb-script -e 5 -j "config_dir=cnfg_STOUT3" -j "config_start=148 config_end=200"
          mdwf_db coulomb-script -e 5 -i "GF_TUNE=0.12 MAX_ITERS=900" --update
          mdwf_db coulomb-script -e 5 --dry-run
          mdwf_db coulomb-script --params"""
        return base + examples

    def custom_validation(self, input_params, job_params, ensemble):
        start = job_params.get("config_start")
        end = job_params.get("config_end")
        if start is not None and end is not None and end < start:
            raise ValidationError("config_end must be >= config_start")
        inc = job_params.get("config_inc")
        if inc is not None and inc < 1:
            raise ValidationError("config_inc must be >= 1")
        nsim = job_params.get("nsim")
        if nsim is not None and nsim < 1:
            raise ValidationError("nsim must be >= 1")


def register(subparsers):
    CoulombCommand().register(subparsers)
