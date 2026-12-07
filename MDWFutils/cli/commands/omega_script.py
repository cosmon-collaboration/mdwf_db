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
