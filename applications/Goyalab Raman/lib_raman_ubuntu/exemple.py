from raman import Raman, RamanError


def raman_run():
    with Raman() as device:
        device.set_exposure(1000)  # ms
        device.set_gain(15)

        example_dark(device)
        # example_capture(device)
        # example_set_laser_power(device, 20)  # %
        # example_laser_off(device)
        # example_capture_with_laser(device, 20)  # Active le laser pendant la mesure


def example_dark(device):
    dark = device.capture_dark()
    print("Dark, 10 premiers pixels", dark[:10])
    return dark


def example_capture(device):
    spectrum = device.capture()
    print("Spectre brut, 10 premiers pixels", spectrum[:10])
    return spectrum


def example_set_laser_power(device, percent):
    device.set_power(percent)  # 0 à 100 %, sans commande d'allumage


def example_laser_off(device):
    device.set_enabled(False)
    device.set_power(0)


def example_capture_with_laser(device, percent):
    dark = device.capture_dark()
    try:
        device.set_power(percent)
        device.set_enabled(True)  # ON
        spectrum = device.capture()
    finally:
        example_laser_off(device)
    corrected = spectrum - dark
    print("Spectre corrigé, 10 premiers pixels", corrected[:10])
    return corrected


if __name__ == "__main__":
    try:
        raman_run()
    except (RamanError, OSError) as error:
        raise SystemExit(str(error)) from error
