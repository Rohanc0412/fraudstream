"""Stand-in for the reasons of a fake model, which SHAP cannot explain."""

from fraudstream.data.event_models import Reason


class FirstFeaturesExplainer:
    """Explainer that gives the first three features as reasons."""

    def explain(self, features: dict[str, float | str]) -> tuple[Reason, ...]:
        """Name three features."""
        names = list(features)[:3]
        return tuple(Reason(feature=n, value=features[n], shap=1.0, text=n) for n in names)
