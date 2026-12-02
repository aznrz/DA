from termcolor import colored

from call_endpoint import send_request


def is_deceptive(request_result):
    return request_result != "truthful"


text = "The overall service was allright"
request_result = send_request(text)

if is_deceptive(request_result):
    print("Probably deceptive review...")
    print(colored(text, 'red'))
else:
    print("Seems to be truthful...")
    print(colored(text, 'green'))
