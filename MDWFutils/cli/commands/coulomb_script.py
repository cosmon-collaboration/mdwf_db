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
