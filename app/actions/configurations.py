from pydantic import Field, SecretStr, validator

from app.services.utils import GlobalUISchemaOptions
from .core import AuthActionConfiguration, ExecutableActionMixin, PullActionConfiguration


class AuthenticateConfig(AuthActionConfiguration, ExecutableActionMixin):
    # The URL is the credential: its path holds the account and a key, and v1 sent nothing else. So it's a
    # secret, masked in the portal and in activity events, and not the connection's base URL, which the
    # portal shows in clear.
    feed_url: SecretStr = Field(
        ...,
        title="NAVSAT feed URL",
        description=(
            "The web-service address NAVSAT gave the account for its vehicles' positions, starting with "
            "https://. It works as a password: anyone with it can read the positions."
        ),
        format="password",
        writeOnly=True,
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["feed_url"],
    )

    @validator("feed_url", pre=True)
    def feed_url_is_trimmed(cls, value):
        # A URL pasted with a space or a newline at either end would fail as an invalid address.
        return value.strip() if isinstance(value, str) else value

    @validator("feed_url")
    def feed_url_is_not_blank(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value():
            raise ValueError("the feed URL must not be blank")
        return value


# v1's connector sent none; Gundi v1 filled it in from the device group's default subject type, which is truck
# for NAVSAT (plan.md, section 0). v2 routing doesn't, so without one EarthRanger makes new subjects rangers.
DEFAULT_SUBJECT_TYPE = "truck"
SUBJECT_TYPE_MAX_LENGTH = 40  # EarthRanger's SubjectSubType.value; a longer one fails at EarthRanger, not in the form
# A subtype value: letters, digits, _ and -, as EarthRanger's are. Spaces at either end are trimmed; a blank is the
# default. In the schema too, so the portal's form shows the problem.
SUBJECT_TYPE_PATTERN = r"^\s*[A-Za-z0-9_-]*\s*$"


class PullObservationsConfig(PullActionConfiguration):
    subject_type: str = Field(
        DEFAULT_SUBJECT_TYPE,
        title="Subject type",
        max_length=SUBJECT_TYPE_MAX_LENGTH,
        regex=SUBJECT_TYPE_PATTERN,
        description=(
            "The EarthRanger subject type value given to vehicles seen for the first time, for example car or "
            "truck: letters, digits, _ or -, no spaces. Defaults to truck. Vehicles already in EarthRanger keep "
            "their type."
        ),
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["run_on_schedule", "subject_type"],
    )

    @validator("subject_type", pre=True, always=True)
    def blank_subject_type_is_the_default(cls, value):
        # The portal saves a cleared field as "", and Gundi drops an empty subject type, which would leave
        # new subjects as EarthRanger's default (rangers).
        if value is None or (isinstance(value, str) and not value.strip()):
            return DEFAULT_SUBJECT_TYPE
        # Kept as typed: EarthRanger's subtype values are case-sensitive (SubjectSubType.value) and Gundi passes
        # the value on unchanged, so a site's own "Pickup_4x4" must reach it as that, not as a new "pickup_4x4".
        return value.strip() if isinstance(value, str) else value
